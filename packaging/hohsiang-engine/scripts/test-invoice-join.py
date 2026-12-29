#!/usr/bin/env python3
"""Run with grpcio + opentelemetry-proto and a local engine binary as argv[1]."""

import copy
import http.client
import json
import runpy
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import grpc
from opentelemetry.proto.collector.trace.v1 import trace_service_pb2 as pb
from opentelemetry.proto.collector.trace.v1 import trace_service_pb2_grpc as rpc

fixture = runpy.run_path(str(Path(__file__).with_name("test-engine-directives.py")))
obj = fixture["obj"]


PRIVATE = "X-Ngo-Invoice-Diag"


def metadata(url, forged):
    doc = fixture["metadata"](url)
    graph = doc["subgraphs"][0]
    graph["name"] = "app"
    objects = graph["objects"]
    hooks = {o["definition"]["pre"]: o for o in objects if o["kind"] == "LifecyclePluginHook"}
    if forged != "hooks":
        objects.remove(hooks["parse"])
    hook = hooks["response"]
    other = hook["definition"]
    other["url"]["value"] = url + "/other"
    other["name"] = "fixture_canary"
    final = copy.deepcopy(hook)
    final["definition"].update(name="phone-policy-final", url={"value": url + "/final"})
    final["definition"]["config"]["request"]["headers"]["additional"] = {
        "TraceParent": {"value": "00-" + "a" * 32 + "-" + "b" * 16 + "-01"},
        "Baggage": {"value": "test=fixture_canary"},
    }
    if forged == "final":
        final["definition"]["config"]["request"]["headers"]["additional"][PRIVATE] = {"value": "private_canary"}
    if forged == "hooks":
        other["config"]["mode"] = {"type": "asynchronous"}
        for plugin in (other, hooks["parse"]["definition"]):
            plugin["config"]["request"]["headers"]["additional"] = {
                PRIVATE: {"value": "private_canary"}, "X-Control": {"value": "ordinary"},
            }
    objects.append(final)
    link = copy.deepcopy(objects[0])
    link["definition"]["name"] = "meteroid"
    if forged == "meteroid":
        link["definition"]["headers"] = {PRIVATE: {"value": "private_canary"}}
    schema = link["definition"]["schema"]["schema"]
    integer = {"type": "named", "name": "int4"}
    schema.update(
        collections=[],
        procedures=[],
        functions=[
            {"name": "get_invoice", "arguments": {"id": {"type": integer}}, "result_type": integer}
        ],
    )
    objects.extend(
        [
            link,
            obj(
                "DataConnectorScalarRepresentation",
                {
                    "dataConnectorName": "meteroid",
                    "dataConnectorScalarType": "int4",
                    "representation": "Int",
                },
            ),
            obj(
                "Command",
                {
                    "name": "GetMeteroidInvoice",
                    "outputType": "Int!",
                    "arguments": [{"name": "id", "type": "Int!"}],
                    "source": {
                        "dataConnectorName": "meteroid",
                        "dataConnectorCommand": {"function": "get_invoice"},
                    },
                },
            ),
            obj(
                "CommandPermissions",
                {
                    "commandName": "GetMeteroidInvoice",
                    "permissions": [{"role": "admin", "allowExecution": True}],
                },
            ),
            obj(
                "Relationship",
                {
                    "name": "readInvoice",
                    "sourceType": "Record",
                    "target": {"command": {"name": "GetMeteroidInvoice"}},
                    "mapping": [
                        {
                            "source": {"fieldPath": [{"fieldName": "pk"}]},
                            "target": {"argument": {"argumentName": "id"}},
                        }
                    ],
                },
            ),
        ]
    )
    return doc


spans, calls, wire, batches = [], [], [], []
finals = []
fail = threading.Event()
failed = threading.Event()


class Collector(rpc.TraceServiceServicer):
    def Export(self, request, context):
        diagnostic_routes.append(dict(context.invocation_metadata()).get("x-synthetic-route"))
        batches.append(request.SerializeToString())
        if fail.is_set():
            failed.set()
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "collector_canary")
        spans.extend(
            s for r in request.resource_spans for scope in r.scope_spans for s in scope.spans
        )
        return pb.ExportTraceServiceResponse()


ordinary = []


class Ordinary(rpc.TraceServiceServicer):
    def Export(self, request, context):
        ordinary_routes.append(dict(context.invocation_metadata()).get("x-synthetic-route"))
        ordinary.extend(
            s for r in request.resource_spans for scope in r.scope_spans for s in scope.spans
        )
        return pb.ExportTraceServiceResponse()


class Connector(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        calls.append("GET")
        self.send_error(405)

    def do_POST(self):
        req = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        hop = req.get("collection", self.path)
        self.server.received.append((hop, self.headers))
        if self.server.hooks and hop in ("/parse", "/other"):
            self.send_response(307)
            self.send_header("Location", hop + "2")
            self.end_headers()
            return
        if hop in ("/parse2", "/other2"):
            self.send_response(204)
            self.end_headers()
            if hop == "/other2":
                self.server.async_done.set()
            return
        if self.server.redirect and hop in ("get_invoice", "/final") and self.path != "/second":
            self.send_response(307)
            self.send_header("Location", "/second")
            self.end_headers()
            return
        if self.path == "/second" and "collection" not in req:
            self.path = "/final"
        if self.path in ("/final", "/other"):
            if self.path == "/final":
                finals.append((self.headers["traceparent"], self.headers.get("baggage")))
            self.send_response(204)
            self.end_headers()
            return
        calls.append(req["collection"])
        status, media = 200, "application/json; charset=utf-8"
        if req["collection"] == "records":
            rows = [{k: i for k in req["query"]["fields"]} for i in self.server.ids]
            body = json.dumps([{"rows": rows}]).encode()
        else:
            wire.append(self.headers["traceparent"])
            status, media, body = self.server.reply
        self.send_response(status)
        if media:
            self.send_header("Content-Type", media)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def run(tmp, ndc, collector, enabled, version, forged, redirect):
    ndc.received = []
    ndc.redirect = redirect
    ndc.hooks = forged == "hooks"
    ndc.async_done = threading.Event()
    auth = {
        "version": "v2",
        "definition": {"mode": {"noAuth": {"role": "admin", "sessionVariables": {}}}},
    }
    (tmp / "auth").write_text(json.dumps(auth))
    (tmp / "metadata").write_text(json.dumps(metadata(f"http://127.0.0.1:{ndc.server_port}", forged)))
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    base = f"http://127.0.0.1:{port}"
    target = collector.add_insecure_port("127.0.0.1:0")
    collector.start()
    if separate:
        normal = grpc.server(ThreadPoolExecutor(2))
        rpc.add_TraceServiceServicer_to_server(Ordinary(), normal)
        diagnostic = target
        target = normal.add_insecure_port("127.0.0.1:0")
        normal.start()
        if forged == "same-sink":
            diagnostic = f"{target}/"
    proc = subprocess.Popen(
        [
            sys.argv[1 if results or separate or enabled or version or redirect else -1],
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--metadata-path",
            str(tmp / "metadata"),
            "--authn-config-path",
            str(tmp / "auth"),
            "--ndc-response-size-limit",
            "256",
            "--otlp-endpoint",
            f"http://127.0.0.1:{target}",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env={
            **otlp_headers,
            "OTEL_BSP_SCHEDULE_DELAY": "50",
            **({
                "HOHSIANG_INVOICE_METEROID_OTLP_ENDPOINT": f"http://127.0.0.1:{diagnostic}",
                "RUST_LOG": "info,opentelemetry-otlp=debug",
            } if separate else {}),
            **({"HOHSIANG_INVOICE_DIAGNOSTICS_VERSION": version} if version else {}),
            **(
                {
                    "HOHSIANG_INVOICE_DIAGNOSTICS_ONLY": "true",
                    "RUST_LOG": "info,opentelemetry-otlp=debug",
                }
                if enabled
                else {}
            ),
        },
    )
    try:
        if separate and (enabled or forged == "same-sink"):
            assert proc.wait(timeout=5) != 0
            return
        for _ in range(100):
            assert proc.poll() is None
            try:
                urllib.request.urlopen(base + "/health", timeout=1).close()
                break
            except OSError:
                time.sleep(0.05)

        def query(headers=None):
            data = json.dumps(
                {"query": "query fixture_canary {records{alias:readInvoice}}"}
            ).encode()
            if isinstance(headers, list):
                conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
                try:
                    conn.putrequest("POST", "/graphql")
                    conn.putheader("Content-Type", "application/json")
                    conn.putheader("Content-Length", str(len(data)))
                    for key, value in headers:
                        conn.putheader(key, value)
                    conn.endheaders(data)
                    response = conn.getresponse()
                    assert response.status == 200 and PRIVATE not in response.headers
                    return response.read()
                finally:
                    conn.close()
            request = urllib.request.Request(
                base + "/graphql", data, {"Content-Type": "application/json", **(headers or {})}
            )
            with urllib.request.urlopen(request, timeout=5) as response:
                assert PRIVATE not in response.headers
                result = response.read()
                assert b"private_canary" not in result and b"v1:" not in result
                return result

        good = b'[{"rows":[{"__value":7}]}]'
        cases = [
            (200, "Application/JSON; note=fixture_canary", good, "json.ok"),
            (
                422,
                "application/json",
                b'{"message":"fixture_canary","details":{}}',
                "json.ndc_error",
            ),
            (422, "application/json", b'{"fixture_canary":1}', "json.invalid_error"),
            (422, "text/plain", b"fixture_canary", "other.invalid_error"),
            (200, None, b"bad", "missing.json"),
            (200, "application/json", b"{}", "json.schema"),
            (200, 'application/json; note="unfinished', b"{}", "unknown.schema"),
            (200, 'application/json; note="a,b;c"', b"{}", "json.schema"),
            (200, "text/plain; broken", b"{}", "unknown.schema"),
            (200, "application/json", b" " * 257, "json.limit"),
            (200, "application/json; charset=utf-8, text/plain", good, "unknown.ok"),
            (200, "application/json;; charset=utf-8", good, "json.ok"),
            (200, 'text/plain; ; note="a,b;c"', good, "other.ok"),
            (200, 'application/json; note="\xe9"', good, "json.ok"),
            (200, 'text/plain; note="\\\xff";', good, "other.ok"),
            (200, "application/json;; note=\xe9", good, "unknown.ok"),
            (200, "application/json;; broken", good, "unknown.ok"),
        ]
        ndc.ids = [1]
        if ndc.hooks:
            ndc.reply = cases[0][:3]
            assert json.loads(query()) == {"data": {"records": [{"alias": 7}]}}
            assert ndc.async_done.wait(5)
            for path in ("/parse", "/other"):
                (first,) = [h for k, h in ndc.received if k == path]
                (second,) = [h for k, h in ndc.received if k == path + "2"]
                (parent,) = first.get_all("traceparent")
                for h in (first, second):
                    assert h.get_all("traceparent") == [parent]
                    assert h.get_all("X-Control") == ["ordinary"]
                    assert PRIVATE not in h, path
            return
        if ndc.redirect:
            ndc.reply = cases[0][:3]
            external = "00-" + "1" * 32 + "-" + "2" * 16 + "-01"
            for headers in [
                {}, {PRIVATE: "private_canary"}, {"traceparent": external},
                {"traceparent": external[:-1] + "0"}, {"traceparent": "bad"},
                {"b3": ""}, {"x-b3-spanid": "bad"}, {"baggage": "x=y"},
                {"traceresponse": "bad"}, {"tracestate": ""},
                [(PRIVATE, ""), (PRIVATE.lower(), "private_canary")],
                [("traceparent", external), ("Traceparent", external)],
            ]:
                ndc.received.clear()
                assert json.loads(query(headers)) == {"data": {"records": [{"alias": 7}]}}
                first, second = [h for k, h in ndc.received if k == "get_invoice"]
                (other,) = [h for k, h in ndc.received if k == "/other"]
                (final,) = [h for k, h in ndc.received if k == "/final"]
                (last,) = [h for k, h in ndc.received if k == "/second"]
                assert len(ndc.received) == 6
                for h in (ndc.received[0][1], second, other, last):
                    assert PRIVATE not in h
                for name, h, redirected in [("meteroid", first, second), ("final", final, last)]:
                    (parent,) = h.get_all("traceparent")
                    assert redirected.get_all("traceparent") == [parent]
                    issue = (enabled or (separate and name == "meteroid")) and version == "v1" and not headers and name != forged
                    if separate and name == "final":
                        assert h["baggage"] == "test=fixture_canary"
                        assert parent == "00-" + "a" * 32 + "-" + "b" * 16 + "-01"
                    assert h.get_all(PRIVATE, []) == ([f"v1:{name}:{parent}"] if issue else []), name
            return
        outputs = []
        expected = {}
        for status, media, body, kind in cases:
            ndc.reply = status, media, body
            outputs.append(query())
            expected[wire[-1]] = (status, "invoice." + kind)
        assert json.loads(outputs[0]) == {"data": {"records": [{"alias": 7}]}}
        for output, (_, _, body, _) in zip(outputs, cases, strict=True):
            if body == good:
                assert output == outputs[0]
            else:
                assert json.loads(output)["errors"]
        assert all(b"fixture_canary" not in o for o in outputs[2:])
        assert calls == ["records", "get_invoice"] * len(cases)
        try:
            query(headers={"x-hasura-role": "not_allowed"})
            raise AssertionError("role was not denied")
        except urllib.error.HTTPError as error:
            assert error.code == 401 and len(calls) == 2 * len(cases)
            outputs.append(error.read())
        ndc.reply = cases[0][:3]
        headers = {
            "traceparent": "00-" + "1" * 32 + "-" + "2" * 16 + "-01",
            "b3": "3" * 32 + "-" + "4" * 16 + "-1",
        }
        with ThreadPoolExecutor(2) as pool:
            assert list(pool.map(query, [headers, {}])) == [outputs[0]] * 2
        (local,) = [h for h in wire[-2:] if h.split("-")[1] not in ("1" * 32, "3" * 32)]
        expected[local] = (200, "invoice.json.ok")
        ndc.ids = [1, 2]
        ndc.reply = 200, "application/json", json.dumps(json.loads(good) * 2).encode()
        outputs.append(query())
        assert json.loads(outputs[-1]) == {"data": {"records": [{"alias": 7}] * 2}}
        ndc.ids = [1]
        ndc.reply = cases[0][:3]
        for _ in range(200):
            if separate:
                if sum(s.name == "/graphql" for s in ordinary) >= len(cases) + 4 and (
                    version != "v1" or len(spans) >= 2 * len(expected)
                ):
                    break
            elif sum(s.name == "/graphql" for s in spans) >= len(cases) + (3 if enabled else 4):
                break
            time.sleep(0.05)
        posts = [s for s in spans if s.name == "query_post"]
        for kind, h in ndc.received:
            parent = h["traceparent"]
            signal = []
            if version == "v1":
                if kind == "get_invoice" and parent in expected:
                    signal = [f"v1:meteroid:{parent}"]
                if not separate and kind == "/final" and parent.split("-")[1] not in ("1" * 32, "3" * 32):
                    signal = [f"v1:final:{parent}"]
            assert h.get_all(PRIVATE, []) == signal, kind
        if separate:
            assert len(finals) == len(cases) + 3
            assert all(b == "test=fixture_canary" for _, b in finals)
            assert sum(s.name == "query_post" for s in ordinary) == 2 * (len(cases) + 3)
            assert any(s.name == "execute_sync_pre_response_plugin" for s in ordinary)
            assert not any(a.key in ("invoice.local", "error.type") for s in ordinary for a in s.attributes)
            if version != "v1":
                assert not batches
                return outputs
            assert len(posts) == len(expected) and len(spans) == 2 * len(posts)
            for batch in batches:
                for resource in pb.ExportTraceServiceRequest.FromString(batch).resource_spans:
                    assert [(a.key, a.value.string_value) for a in resource.resource.attributes] == [
                        ("service.name", "engine-meteroid-diagnostics")
                    ]
            normal_ids = {(s.trace_id, s.span_id, s.parent_span_id, s.name) for s in ordinary}
            for s in spans:
                assert (s.trace_id, s.span_id, s.parent_span_id, s.name) in normal_ids
                assert not s.status.code
        elif not enabled:
            assert len(posts) == 2 * (len(cases) + 3) and not any(
                a.key == "error.type" for s in posts for a in s.attributes
            )
            assert finals and all(b == "test=fixture_canary" for _, b in finals)
            return outputs
        assert not any(b"fixture_canary" in b for b in batches)
        if not separate:
            assert len(posts) == 2 * (len(expected) + 1), len(posts)
        index = {(s.trace_id, s.span_id): s for s in spans}
        assert len(index) == len(spans)
        for s in spans:
            assert not (s.trace_state or s.events or s.links or s.status.message)
            if not s.attributes:
                continue
            assert s.name == "query_post" and len(s.attributes) == 2
            attrs = {a.key: a.value for a in s.attributes}
            (child,) = [
                c for c in spans if c.trace_id == s.trace_id and c.parent_span_id == s.span_id
            ]
            assert child.name == "send_request"
            key = f"00-{s.trace_id.hex()}-{child.span_id.hex()}-01"
            actual = attrs["http.response.status_code"].int_value, attrs["error.type"].string_value
            assert actual == expected.pop(key), actual
            if not separate:
                while s.parent_span_id:
                    s = index[s.trace_id, s.parent_span_id]
                assert s.name == "/graphql"
        assert not expected
        if not separate:
            assert len(finals) == len(cases) + 3
            parents = [s for s in spans if s.name == "execute_sync_pre_response_plugin"]
            assert len(parents) == len(cases) + 2, len(parents)
            assert len({s.trace_id for s in parents}) == len(parents)
            for parent in parents:
                assert index[parent.trace_id, parent.parent_span_id].name == "/graphql"
                assert finals.count((f"00-{parent.trace_id.hex()}-{parent.span_id.hex()}-01", None)) == 1
        fail.set()
        assert query() == outputs[0] and failed.wait(10)
        assert query() == outputs[0]
        fail.clear()
        before = len(spans)
        assert query() == outputs[0]
        for _ in range(200):
            if len(spans) > before:
                break
            time.sleep(0.05)
        assert len(spans) > before
        assert calls.count("get_invoice") == calls.count("records") == len(cases) + 6
        assert "GET" not in calls
        return outputs
    finally:
        if separate:
            normal.stop(0).wait()
        proc.terminate()
        stdout, stderr = proc.communicate(timeout=10)
        for stream in (stdout, stderr, *batches):
            assert b"private_canary" not in stream and b"v1:meteroid:" not in stream and b"v1:final:" not in stream
        if forged == "same-sink":
            assert b"separate endpoint" in stderr
        if separate and enabled:
            assert b"conflicting invoice diagnostics" in stderr
        if enabled or separate:
            if failed.is_set():
                assert b"invoice trace export failed" in stderr
            for stream in (stdout, stderr, *batches):
                assert b"general_canary" not in stream and b"traces_canary" not in stream
                assert b"collector_canary" not in stream
                assert b"fixture_canary" not in stream


if __name__ == "__main__":
    results = []
    modes = [
        (False, None, False, False),
        (True, None, False, False),
        (True, "v1", False, False),
        (True, "v1", False, True),
        (True, "v2", False, True),
        (False, "v1", "final", True),
        (True, "v1", "final", True),
        (True, "v1", "meteroid", True),
        (False, None, "hooks", True),
        (False, "v1", "hooks", True),
        (True, "v1", "hooks", True),
    ]
    general = {"OTEL_EXPORTER_OTLP_HEADERS": "x-synthetic-route=general_canary"}
    traces = {"OTEL_EXPORTER_OTLP_TRACES_HEADERS": "x-synthetic-route=traces_canary"}
    for separate, (enabled, version, forged, redirect), otlp_headers, expected_route in [
        *((False, mode, {}, None) for mode in modes),
        (True, (False, "v1", False, True), general, "general_canary"),
        (True, (False, "v1", False, True), traces, "traces_canary"),
        (True, (False, "v1", False, True), general | traces, "traces_canary"),
        *((True, mode, {}, None) for mode in [
            (False, "v1", False, True), (False, "v1", "meteroid", True),
            (False, "v1", "final", True), (False, "v1", "hooks", True),
            (False, "v1", "same-sink", False),
            (True, "v1", False, False), (False, None, False, False),
            (False, "v2", False, False), (False, "v1", False, False),
        ]),
        (False, (False, None, False, False), {}, None),
    ]:
        ordinary_routes, diagnostic_routes = [], []
        ordinary.clear()
        failed.clear()
        collector = grpc.server(ThreadPoolExecutor(2))
        rpc.add_TraceServiceServicer_to_server(Collector(), collector)
        for items in (calls, wire, spans, batches, finals):
            items.clear()
        with (
            tempfile.TemporaryDirectory() as tmp,
            ThreadingHTTPServer(("127.0.0.1", 0), Connector) as ndc,
        ):
            threading.Thread(target=ndc.serve_forever, daemon=True).start()
            try:
                results.append(run(Path(tmp), ndc, collector, enabled, version, forged, redirect))
            finally:
                ndc.shutdown()
                collector.stop(0).wait()
        if separate and version == "v1" and not enabled and not forged:
            assert set(ordinary_routes) == {expected_route}
            assert set(diagnostic_routes) == {None}, expected_route
    assert results[0] == results[1] == results[2]
    assert all(result == results[0] for result in results[-4:])
    print(f"PASS: {len(results)} modes, wire parity, parentage, redaction, rejection, 307, isolated OTLP and rollback")