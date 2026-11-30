#!/usr/bin/env python3
"""Exercise the patched engine over HTTP/WS against an isolated NDC producer.

This is synthetic engine behavior evidence, not NGO authorization or release
acceptance. Every mutation writes only to the fixture's in-memory log. Both
positive writes and excluded/invalid zero-write controls are observed on wire.
"""
import argparse
import copy
import hashlib
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
from pathlib import Path
import re
import socket
import subprocess
import tarfile
import threading
import time
import urllib.error
import urllib.request

PHONE = "0912345678"
REVISION = "e2fe50dc76b934d5c3bb3e14c8b763160be30c7f"
PATCH = "6d5b4cee0d0cfb722b4760dea7f4978f1130bc39c3bd10b3d22a1ecb3e9d2a3e"
VERSION = "engine ngo1171-e2fe50dc-6d5b4cee"

def obj(kind, definition):
    return {"kind": kind, "version": "v1", "definition": definition}

def metadata(endpoint):
    named = lambda name: {"type": "named", "name": name}
    schema = {
        "scalar_types": {
            "text": {"representation": {"type": "string"}, "aggregate_functions": {},
                     "comparison_operators": {"_eq": {"type": "equal"}}},
            "int4": {"representation": {"type": "int32"}, "aggregate_functions": {},
                     "comparison_operators": {"_eq": {"type": "equal"}}},
        },
        "object_types": {"record": {"fields": {
            "pk": {"type": named("int4"), "arguments": {}},
            "phone": {"type": named("text"), "arguments": {}},
        }, "foreign_keys": {}}},
        "collections": [{"name": "records", "arguments": {}, "type": "record",
                         "uniqueness_constraints": {"pk": {"unique_columns": ["pk"]}}}],
        "functions": [],
        "procedures": [{"name": "record", "arguments": {"value": {"type": named("text")}},
                        "result_type": named("int4")}],
    }
    capabilities = {"version": "0.2.0", "capabilities": {
        "query": {"variables": {}}, "mutation": {"transactional": {}},
    }}
    objects = [
        obj("DataConnectorLink", {
            "name": "fixture", "url": {"singleUrl": {"value": endpoint}},
            "schema": {"version": "v0.2", "schema": schema, "capabilities": capabilities},
        }),
        obj("DataConnectorScalarRepresentation", {
            "dataConnectorName": "fixture", "dataConnectorScalarType": "text",
            "representation": "String",
        }),
        obj("DataConnectorScalarRepresentation", {
            "dataConnectorName": "fixture", "dataConnectorScalarType": "int4",
            "representation": "Int",
        }),
        obj("ObjectType", {
            "name": "Record", "fields": [
                {"name": "pk", "type": "Int!"}, {"name": "phone", "type": "String!"}],
            "globalIdFields": ["pk"],
            "graphql": {"typeName": "Record", "apolloFederation": {"keys": [{"fields": ["pk"]}]}},
            "dataConnectorTypeMapping": [{
                "dataConnectorName": "fixture", "dataConnectorObjectType": "record",
                "fieldMapping": {name: {"column": {"name": name}} for name in ["pk", "phone"]},
            }],
        }),
        obj("Model", {
            "name": "Records", "objectType": "Record", "globalIdSource": True,
            "source": {"dataConnectorName": "fixture", "collection": "records"},
            "orderableFields": [],
            "graphql": {
                "selectUniques": [{"queryRootField": "recordByPk", "uniqueIdentifier": ["pk"]}],
                "selectMany": {"queryRootField": "records",
                               "subscription": {"rootField": "recordsStream", "pollingIntervalMs": 50}},
                "apolloFederation": {"entitySource": True},
            },
        }),
        obj("TypePermissions", {"typeName": "Record", "permissions": [
            {"role": "admin", "output": {"allowedFields": ["pk", "phone"]}},
        ]}),
        obj("ModelPermissions", {"modelName": "Records", "permissions": [
            {"role": "admin", "select": {"filter": None, "allowSubscriptions": True}},
        ]}),
        obj("Command", {
            "name": "RecordWrite", "arguments": [{"name": "value", "type": "String!"}],
            "outputType": "Int!",
            "source": {"dataConnectorName": "fixture",
                       "dataConnectorCommand": {"procedure": "record"},
                       "argumentMapping": {"value": "value"}},
            "graphql": {"rootFieldName": "recordWrite", "rootFieldKind": "Mutation"},
        }),
        obj("CommandPermissions", {"commandName": "RecordWrite", "permissions": [
            {"role": "admin", "allowExecution": True},
        ]}),
    ]
    for phase, path in [("parse", "/parse"), ("response", "/final")]:
        request = {"headers": {"additional": {}}, "session": {},
                   "rawRequest": {"query": {}, "variables": {}}}
        config = {"request": request}
        if phase == "response":
            config["mode"] = {"type": "synchronous", "onPluginFailure": "fail"}
            request["rawResponse"] = {}
        objects.append(obj("LifecyclePluginHook", {
            "name": "fixture-" + phase, "url": {"value": endpoint + path},
            "pre": phase, "config": config,
        }))
    return {"version": "v2", "supergraph": {"objects": [obj("GraphqlConfig", {
        "query": {"rootOperationTypeName": "Query"},
        "mutation": {"rootOperationTypeName": "Mutation"},
        "subscription": {"rootOperationTypeName": "Subscription"},
        "apolloFederation": {"enableRootFields": True},
    })]}, "subgraphs": [{"name": "fixture", "objects": objects}]}

class State:
    def __init__(self):
        self.lock = threading.Lock()
        self.clear()
    def clear(self):
        with getattr(self, "lock", threading.Lock()):
            self.requests, self.hooks, self.writes = [], [], []
            self.responses = {}
    def snapshot(self):
        with self.lock:
            return copy.deepcopy({"requests": self.requests, "hooks": self.hooks,
                                  "writes": self.writes})

def handler(state):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *unused):
            pass
        def send_json(self, status, value):
            data = json.dumps(value).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            control = globals().get("_PHONE_ENGINE_HOOK_FAULT")
            if control is not None and self.path == control["phase"]:
                import socket as hook_fault_socket
                import time as hook_fault_time
                with state.lock:
                    state.hooks.append({"path": self.path, "body": body})
                    control["hits"] += 1
                    if not control["reached"].is_set():
                        control["reached_at"] = hook_fault_time.monotonic()
                    control["reached"].set()
                try:
                    if control["mode"] == "status500":
                        self.send_json(500, {"private": PHONE})
                    elif control["mode"] == "invalid-json":
                        invalid_body = ('{"private":' + json.dumps(PHONE)).encode()
                        self.send_response(200)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(invalid_body)))
                        self.end_headers()
                        self.wfile.write(invalid_body)
                    elif control["mode"] == "disconnect":
                        self.close_connection = True
                        try:
                            self.connection.shutdown(hook_fault_socket.SHUT_RDWR)
                        except OSError:
                            pass
                        self.connection.close()
                    elif control["mode"] == "timeout":
                        # Only the engine deadline may complete this request.
                        # The test releases this handler after observing the client.
                        control["release"].wait()
                    else:
                        raise AssertionError("unsupported synthetic hook fault")
                finally:
                    control["returned"].set()
                return
            with state.lock:
                if self.path in {"/parse", "/final"}:
                    state.hooks.append({"path": self.path, "body": body})
                    replacement = state.responses.get(self.path)
                    if replacement is not None:
                        self.send_json(*replacement)
                    else:
                        self.send_response(204)
                        self.end_headers()
                    return
                state.requests.append({"path": self.path, "body": body})
                if self.path == "/query":
                    assert body["collection"] == "records", body
                    fields = body["query"].get("fields", {})
                    row = {}
                    for alias, field in fields.items():
                        assert field["type"] == "column", field
                        row[alias] = {"pk": 1, "phone": PHONE}[field["column"]]
                    variables = body.get("variables")
                    count = len(variables) if variables is not None else 1
                    self.send_json(200, [{"rows": [row]} for _ in range(count)])
                elif self.path == "/mutation":
                    results = []
                    for operation in body["operations"]:
                        assert operation["name"] == "record", operation
                        state.writes.append(operation["arguments"]["value"])
                        results.append({"type": "procedure", "result": len(state.writes)})
                    self.send_json(200, {"operation_results": results})
                else:
                    self.send_json(404, {"message": "unexpected fixture path"})
    return Handler

def graphql(endpoint, query, variables=None, operation=None):
    payload = {"query": query, "variables": variables or {}}
    if operation is not None:
        payload["operationName"] = operation
    request = urllib.request.Request(endpoint + "/graphql", data=json.dumps(payload).encode(),
                                     headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=20) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read())

WS_SCRIPT = r"""
const [url, query, raw] = process.argv.slice(1);
const socket = new WebSocket(url, "graphql-transport-ws");
const frames = [];
let finished = false;
const timer = setTimeout(() => finish({timeout: true}), 20000);
function finish(extra = {}) {
  if (finished) return;
  finished = true;
  clearTimeout(timer);
  if (socket.readyState === WebSocket.OPEN)
    socket.send(JSON.stringify({id: "fixture", type: "complete"}));
  socket.close();
  process.stdout.write(JSON.stringify({frames, ...extra}));
}
socket.onopen = () => socket.send(JSON.stringify({type: "connection_init", payload: {}}));
socket.onmessage = event => {
  const message = JSON.parse(event.data);
  frames.push(message);
  if (message.type === "connection_ack")
    socket.send(JSON.stringify({id: "fixture", type: "subscribe",
      payload: {query, variables: JSON.parse(raw)}}));
  if (["next", "error"].includes(message.type)) finish();
};
socket.onerror = () => finish({transportError: true});
socket.onclose = () => { if (!finished) finish({closedBeforeResult: true}); };
"""

WS_REWRITE_SCRIPT = r"""
const [url, query, kind] = process.argv.slice(1);
const socket = new WebSocket(url, "graphql-transport-ws");
socket.binaryType = "arraybuffer";
const frames = [];
let finished = false;
let terminal = false;
const timer = setTimeout(() => finish({timeout: true}), 20000);
function finish(extra = {}) {
  if (finished) return;
  finished = true;
  clearTimeout(timer);
  if (socket.readyState === WebSocket.OPEN)
    socket.send(JSON.stringify({id: "fixture-rewrite", type: "complete"}));
  socket.close();
  process.stdout.write(JSON.stringify({frames, ...extra}));
}
socket.onopen = () => socket.send(JSON.stringify({type: "connection_init", payload: {}}));
socket.onmessage = event => {
  if (typeof event.data !== "string") {
    frames.push({binary: true, raw: Buffer.from(event.data).toString("utf8")});
    return finish({invalidFrame: true});
  }
  let message;
  try { message = JSON.parse(event.data); }
  catch { return finish({invalidFrame: true}); }
  frames.push(message);
  if (message.type === "ping" || message.type === "pong") {
    if (Object.keys(message).some(key => !["type", "payload"].includes(key)) ||
        (message.payload !== undefined && message.payload !== null &&
         (typeof message.payload !== "object" || Array.isArray(message.payload))))
      return finish({invalidFrame: true});
    if (message.type === "ping") socket.send(JSON.stringify({type: "pong"}));
    return;
  }
  if (terminal) return finish({unexpectedAfterTerminal: true});
  if (message.type === "connection_ack") {
    socket.send(JSON.stringify({id: "fixture-rewrite", type: "subscribe",
      payload: {query, variables: {}}}));
    return;
  }
  if (message.id !== "fixture-rewrite") return finish({invalidFrame: true});
  if (message.type === "error") {
    terminal = true;
    setTimeout(() => finish(), 300);
  } else if (message.type === "complete") {
    finish();
  } else if (message.type === "next" && kind === "subscription") {
    setTimeout(() => finish(), 300);
  } else if (message.type !== "next") {
    finish({invalidFrame: true});
  }
};
socket.onerror = () => finish({transportError: true});
socket.onclose = () => { if (!finished) finish({closedBeforeResult: true}); };
"""

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime-info", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--engine-port", type=int, default=0)
    parser.add_argument("--fixture-port", type=int, default=0)
    parser.add_argument("--node", default="node")
    args = parser.parse_args()
    runtime = json.loads(args.runtime_info.read_bytes())
    assert runtime["source"]["upstream"]["revision"] == REVISION
    assert runtime["source"]["patch"]["sha256"] == PATCH
    assert runtime["engineVersion"] == VERSION
    image = runtime["engineImage"]
    assert re.fullmatch(r"sha256:[0-9a-f]{64}", image)
    output = args.output_dir.resolve()
    output.mkdir(parents=True, exist_ok=True)
    state = State()
    server = ThreadingHTTPServer(("127.0.0.1", args.fixture_port), handler(state))
    args.fixture_port = server.server_address[1]
    if args.engine_port == 0:
        with socket.socket() as reserve:
            reserve.bind(("127.0.0.1", 0))
            args.engine_port = reserve.getsockname()[1]
    threading.Thread(target=server.serve_forever, daemon=True).start()
    files = {
        "open_dd.json": json.dumps(metadata(f"http://127.0.0.1:{args.fixture_port}")).encode(),
        "auth_config.json": json.dumps({"version": "v2", "definition": {"mode": {
            "noAuth": {"role": "admin", "sessionVariables": {}}}}}).encode(),
    }
    for name, raw in files.items():
        (output / name).write_bytes(raw)
    archive = io.BytesIO()
    with tarfile.open(fileobj=archive, mode="w") as tar:
        directory = tarfile.TarInfo("fixture")
        directory.type, directory.mode, directory.uid, directory.gid = tarfile.DIRTYPE, 0o500, 1000, 1000
        tar.addfile(directory)
        for name, raw in files.items():
            info = tarfile.TarInfo("fixture/" + name)
            info.size, info.mode, info.uid, info.gid = len(raw), 0o400, 1000, 1000
            tar.addfile(info, io.BytesIO(raw))
    name = "ngo1171-engine-directives-" + str(int(time.time() * 1000))
    created = False
    process = None
    results = []
    endpoint = f"http://127.0.0.1:{args.engine_port}"
    report = {"evidenceKind": "SYNTHETIC_ENGINE_HTTP_CONNECTOR_TEST",
              "runtime": runtime, "releaseReady": False, "cases": results,
              "scope": "Owned synthetic NDC, parse/final hooks and in-memory mutation state; not NGO role/audit acceptance."}
    def case(label, query, expected=None, variables=None, operation=None,
             error=False, writes=None, no_connector=False, no_phone=False):
        state.clear()
        status, body = graphql(endpoint, query, variables, operation)
        observed = state.snapshot()
        item = {"name": label, "request": {"query": query, "variables": variables or {},
                                          "operationName": operation},
                "status": status, "body": body, "observed": observed}
        results.append(item)
        try:
            if error:
                assert status in {200, 400}, (status, body)
                assert body.get("errors") and not body.get("data"), body
            else:
                assert status == 200 and not body.get("errors"), (status, body)
                assert body.get("data") == expected, body
                finals = [h["body"] for h in observed["hooks"] if h["path"] == "/final"]
                assert finals and finals[-1].get("response") == body, finals
            assert observed["writes"] == (writes or []), observed["writes"]
            if no_connector:
                assert not observed["requests"], observed["requests"]
            if no_phone:
                assert PHONE not in json.dumps(body), body
                assert all('"column": "phone"' not in json.dumps(r["body"])
                           for r in observed["requests"]), observed["requests"]
            item["result"] = "PASS"
        except AssertionError as failure:
            item["result"], item["failure"] = "FAIL", str(failure)
        return body

    def route_case(label, path, method="GET", payload=None, expected_status=404):
        state.clear()
        connection = http.client.HTTPConnection("127.0.0.1", args.engine_port, timeout=10)
        try:
            connection.request(method, path,
                               body=json.dumps(payload).encode() if payload is not None else None,
                               headers={"Content-Type": "application/json"})
            response = connection.getresponse()
            status, raw = response.status, response.read()
        finally:
            connection.close()
        observed = state.snapshot()
        item = {"name": label, "method": method, "path": path, "status": status,
                "bodyBytes": len(raw), "bodySha256": hashlib.sha256(raw).hexdigest(),
                "bodyRetained": False, "observed": observed}
        results.append(item)
        try:
            assert status == expected_status, status
            assert raw == b"", "route response must be empty, without a plan or phone"
            assert observed == {"requests": [], "hooks": [], "writes": []}, observed
            item["result"] = "PASS"
        except AssertionError as failure:
            item["result"], item["failure"] = "FAIL", str(failure)
    def replacement_case(label, phase, replacement, query, *, transport="http",
                         kind="query", hook_status=200, expected_status=200,
                         expected_type="error", expected_body=None, writes=None):
        state.clear()
        with state.lock:
            state.responses[phase] = (hook_status, replacement)
        item = {"name": label, "phase": phase, "transport": transport,
                "hookStatus": hook_status}
        results.append(item)
        try:
            if transport == "http":
                status, reply = graphql(endpoint, query)
                item.update(status=status, reply=reply)
                assert status == expected_status, (status, reply)
                if expected_body is not None:
                    assert reply == expected_body, reply
                else:
                    assert reply.get("errors") and not reply.get("data"), reply
            else:
                run = subprocess.run(
                    [args.node, "-e", WS_REWRITE_SCRIPT,
                     endpoint.replace("http:", "ws:") + "/graphql", query, kind],
                    capture_output=True, text=True, timeout=25)
                reply = json.loads(run.stdout)
                item["reply"] = reply
                assert run.returncode == 0, (run.returncode, run.stderr)
                assert not any(reply.get(key) for key in [
                    "timeout", "invalidFrame", "unexpectedAfterTerminal",
                    "transportError", "closedBeforeResult"]), reply
                # Keep control frames in reply for the whole-response no-PHONE check.
                frames = [frame for frame in reply["frames"]
                          if frame.get("type") not in {"connection_ack", "ping", "pong"}]
                expected_types = ([expected_type] if expected_type == "error"
                                  or kind == "subscription" else ["next", "complete"])
                assert [frame.get("type") for frame in frames] == expected_types, reply
                assert all(frame.get("id") == "fixture-rewrite" for frame in frames), reply
                if expected_type == "error":
                    assert isinstance(frames[0].get("payload"), list) and frames[0]["payload"], reply
                    assert all(isinstance(error.get("message"), str) and error["message"]
                               for error in frames[0]["payload"]), reply
                    if expected_body is not None:
                        assert frames[0]["payload"] == expected_body["errors"], reply
                else:
                    assert frames[0].get("payload") == expected_body, reply
            assert PHONE not in json.dumps(reply), reply
            observed = state.snapshot()
            item["observed"] = observed
            assert observed["writes"] == (writes or []), observed
            assert any(hook["path"] == phase for hook in observed["hooks"]), observed
            if phase == "/parse":
                assert not observed["requests"], observed
                if transport == "ws":
                    assert not any(hook["path"] == "/final" for hook in observed["hooks"]), observed
            elif transport == "ws" and kind == "subscription":
                queries = [request for request in observed["requests"] if request["path"] == "/query"]
                if expected_type == "error":
                    assert len(queries) == 1, observed
                else:
                    assert len(queries) > 1, observed
            item["result"] = "PASS"
        except Exception as failure:
            item["result"], item["failure"] = "FAIL", str(failure)

    try:
        subprocess.run(["docker", "create", "--name", name, "--network", "host", image,
                        "--metadata-path", "/fixture/open_dd.json",
                        "--authn-config-path", "/fixture/auth_config.json",
                        "--host", "127.0.0.1", "--port", str(args.engine_port)],
                       check=True, stdout=subprocess.PIPE)
        created = True
        subprocess.run(["docker", "cp", "--archive", "-", name + ":/"],
                       input=archive.getvalue(), check=True, stdout=subprocess.PIPE)
        with (output / "engine.log").open("wb") as log:
            process = subprocess.Popen(["docker", "start", "--attach", name],
                                       stdout=log, stderr=subprocess.STDOUT)
            for _ in range(100):
                if process.poll() is not None:
                    raise RuntimeError("fixture engine exited before readiness; see engine.log")
                try:
                    with urllib.request.urlopen(endpoint + "/health", timeout=1) as r:
                        if r.status == 200:
                            break
                except OSError:
                    time.sleep(0.2)
            else:
                raise RuntimeError("fixture engine did not become ready")

            route_case("health-before-explain", "/health", expected_status=200)
            explain_payloads = [
                ("query", {"query": "{records{phone}}"}),
                ("literal", {"query": 'mutation{recordWrite(value:"' + PHONE + '")}'}),
                ("variable", {"query": "mutation($value:String!){recordWrite(value:$value)}",
                              "variables": {"value": PHONE}}),
            ]
            explain_paths = [
                ("exact", "/v1/explain"),
                ("query-string", "/v1/explain?diagnostic=1"),
                ("trailing-slash", "/v1/explain/"),
                ("path-prefix", "/v1/explain/child"),
                ("prefix-suffix", "/v1/explain-other"),
                ("double-slash", "/v1//explain"),
                ("dot-segment", "/v1/./explain"),
                ("parent-segment", "/v1/child/../explain"),
                ("encoded-letter", "/v1/%65xplain"),
                ("encoded-slash", "/v1%2Fexplain"),
            ]
            for variant, path in explain_paths:
                route_case("explain-" + variant + "-get", path)
                for payload_name, payload in explain_payloads:
                    route_case("explain-" + variant + "-" + payload_name,
                               path, method="POST", payload=payload)
            route_case("health-after-explain", "/health", expected_status=200)
            for directive, included in [("@skip(if:true)", False), ("@skip(if:false)", True),
                                        ("@include(if:true)", True), ("@include(if:false)", False)]:
                case("literal-" + directive, "{records " + directive + "{phone}}",
                     {"records": [{"phone": PHONE}]} if included else {},
                     no_connector=not included, no_phone=not included)
            for skip in [False, True]:
                for include in [False, True]:
                    for reverse in [False, True]:
                        directives = ["@skip(if:$skip)", "@include(if:$include)"]
                        if reverse:
                            directives.reverse()
                        included = not skip and include
                        case(f"truth-table-{skip}-{include}-{reverse}",
                             "query($skip:Boolean!,$include:Boolean!){records "
                             + " ".join(directives) + "{phone}}",
                             {"records": [{"phone": PHONE}]} if included else {},
                             {"skip": skip, "include": include},
                             no_connector=not included, no_phone=not included)
            case("named-fragment-excluded", "{__typename ...Hidden @skip(if:true)} "
                 "fragment Hidden on Query {records{phone}}", {"__typename": "Query"},
                 no_connector=True, no_phone=True)
            case("inline-fragment-excluded", "{__typename ... @include(if:false){records{phone}}}",
                 {"__typename": "Query"}, no_connector=True, no_phone=True)
            case("repeated-fragment", "{...Hidden @skip(if:true) __typename ...Hidden @include(if:true)} "
                 "fragment Hidden on Query{records{phone}}",
                 {"__typename": "Query", "records": [{"phone": PHONE}]})
            case("excluded-parent-does-not-merge-phone",
                 "{records @skip(if:true){phone} records{pk}}",
                 {"records": [{"pk": 1}]}, no_phone=True)
            case("excluded-child", "{records{pk phone@include(if:false)}}",
                 {"records": [{"pk": 1}]}, no_phone=True)
            case("empty-child-selection", "{records{phone@skip(if:true)}}",
                 {"records": [{}]}, no_phone=True)
            operations = "query Hidden($show:Boolean!=false){records@include(if:$show){phone}} " \
                         "query Visible{records{phone}}"
            case("selected-hidden-default", operations, {}, operation="Hidden",
                 no_connector=True, no_phone=True)
            case("selected-hidden-override", operations, {"records": [{"phone": PHONE}]},
                 {"show": True}, "Hidden")
            case("selected-visible", operations, {"records": [{"phone": PHONE}]},
                 operation="Visible")
            case("nullable-non-null-default", "query($show:Boolean=true){records@include(if:$show){phone}}",
                 {"records": [{"phone": PHONE}]})
            for i, (query, variables) in enumerate([
                ("query($show:Boolean!){records@include(if:$show){phone}}", {}),
                ("query($show:Boolean!){records@include(if:$show){phone}}", {"show": None}),
                ("query($show:Boolean!){records@include(if:$show){phone}}", {"show": "false"}),
                ("query($show:Boolean!){records@include(if:$show){phone}}", {"show": 0}),
                ("query($show:Boolean=null){records@include(if:$show){phone}}", {"show": True}),
                ("query($show:Boolean!=1){records@include(if:$show){phone}}", {"show": True}),
                ("{records@skip(if:true,if:false){phone}}", {}),
                ("{records@skip(if:true)@skip(if:false){phone}}", {}),
                ("{records@include(unless:true){phone}}", {}),
                ("query@skip(if:true){records{phone}}", {}),
                ("{records@skip(if:true){unknown}}", {}),
                ("{...A@skip(if:true)} fragment A on Query{...A}", {}),
                ('mutation{recordWrite(value:1)@skip(if:true)}', {}),
            ]):
                case("invalid-" + str(i), query, variables=variables, error=True,
                     no_connector=True, no_phone=True)
            case("excluded-mutation-literal", 'mutation{recordWrite(value:"excluded")@skip(if:true)}',
                 {}, no_connector=True, no_phone=True)
            case("excluded-mutation-variable",
                 'mutation($run:Boolean!){recordWrite(value:"excluded")@include(if:$run)}',
                 {}, {"run": False}, no_connector=True, no_phone=True)
            case("positive-mutation", 'mutation{recordWrite(value:"included")}',
                 {"recordWrite": 1}, writes=["included"])
            case("mixed-mutation", 'mutation{hidden:recordWrite(value:"excluded")@skip(if:true) '
                 'shown:recordWrite(value:"included")}', {"shown": 1}, writes=["included"])
            case("first-included-mutation-order", 'mutation{b:recordWrite(value:"second")@skip(if:true) '
                 'a:recordWrite(value:"first") b:recordWrite(value:"second")}',
                 {"a": 1, "b": 2}, writes=["first", "second"])
            state.clear()
            status, relay = graphql(endpoint, "{records{id}}")
            assert status == 200 and not relay.get("errors"), relay
            node_id = relay["data"]["records"][0]["id"]
            for show in [False, True]:
                expected = {"__typename": "Record", **({"phone": PHONE} if show else {})}
                case("relay-interface-" + str(show),
                     "query($id:ID!,$show:Boolean!){node(id:$id){__typename ... on Record@include(if:$show){phone}}}",
                     {"node": expected}, {"id": node_id, "show": show}, no_phone=not show)
                case("federation-union-" + str(show),
                     'query($show:Boolean!){_entities(representations:[{__typename:"Record",pk:1}])'
                     '{__typename ... on Record@include(if:$show){phone}}}',
                     {"_entities": [expected]}, {"show": show}, no_phone=not show)
            for show in [False, True]:
                state.clear()
                query = "subscription($show:Boolean!){recordsStream{pk phone@include(if:$show)}}"
                run = subprocess.run([args.node, "-e", WS_SCRIPT, endpoint.replace("http:", "ws:") + "/graphql",
                                      query, json.dumps({"show": show})], capture_output=True, text=True, timeout=25)
                reply = json.loads(run.stdout)
                time.sleep(0.15)
                observed = state.snapshot()
                item = {"name": "subscription-child-" + str(show), "reply": reply, "observed": observed}
                results.append(item)
                try:
                    assert run.returncode == 0 and not any(reply.get(k) for k in ["timeout", "transportError", "closedBeforeResult"]), reply
                    frame = next(f for f in reply["frames"] if f["type"] == "next")
                    expected = {"recordsStream": [{"pk": 1, **({"phone": PHONE} if show else {})}]}
                    assert frame["payload"].get("data") == expected and not frame["payload"].get("errors"), reply
                    assert not observed["writes"], observed
                    if not show:
                        assert PHONE not in json.dumps(reply), reply
                        assert all('"column": "phone"' not in json.dumps(r["body"]) for r in observed["requests"]), observed
                    item["result"] = "PASS"
                except (AssertionError, StopIteration) as failure:
                    item["result"], item["failure"] = "FAIL", str(failure)
            safe_error = {"data": None, "errors": [{"message": "PermissionDenied: operation denied."}]}
            safe_data = {"data": {"records": [{"phone": "****5678"}]}}
            replacement_case("http-final-data-replacement", "/final", safe_data,
                             "{records{phone}}", expected_body=safe_data)
            replacement_case("http-final-safe-error-replacement", "/final", safe_error,
                             "{records{phone}}", expected_body=safe_error)
            for label, malformed in [
                ("null", None), ("scalar", PHONE), ("missing-data", {}),
                ("empty-errors", {"data": None, "errors": []}),
                ("extra-field", {"data": {}, "private": PHONE}),
                ("malformed-error", {"data": None, "errors": [{"message": PHONE, "private": PHONE}]}),
            ]:
                replacement_case("http-final-invalid-" + label, "/final", malformed,
                                 "{records{phone}}", expected_status=500)
            replacement_case("http-final-400-private-body", "/final", {"private": PHONE},
                             "{records{phone}}", hook_status=400, expected_status=400)
            replacement_case("ws-parse-query-denial", "/parse", safe_error, "{records{phone}}",
                             transport="ws", expected_body=safe_error)
            replacement_case("ws-parse-subscription-denial", "/parse", safe_error,
                             "subscription{recordsStream{phone}}", transport="ws",
                             kind="subscription", expected_body=safe_error)
            replacement_case("ws-final-query-data-replacement", "/final", safe_data,
                             "{records{phone}}", transport="ws", expected_type="next",
                             expected_body=safe_data)
            replacement_case("ws-final-query-denial", "/final", safe_error,
                             "{records{phone}}", transport="ws", expected_body=safe_error)
            replacement_case("ws-final-postcommit-denial", "/final", safe_error,
                             'mutation{recordWrite(value:"committed-before-final-error")}',
                             transport="ws", kind="mutation", expected_body=safe_error,
                             writes=["committed-before-final-error"])
            replacement_case("ws-final-subscription-denial-stops-polling", "/final", safe_error,
                             "subscription{recordsStream{phone}}", transport="ws",
                             kind="subscription", expected_body=safe_error)
            stream_data = {"data": {"recordsStream": [{"phone": "****5678"}]}}
            replacement_case("ws-final-subscription-data-keeps-polling", "/final", stream_data,
                             "subscription{recordsStream{phone}}", transport="ws",
                             kind="subscription", expected_type="next", expected_body=stream_data)
            replacement_case("ws-final-invalid-null", "/final", None,
                             "{records{phone}}", transport="ws")
            replacement_case("ws-final-400-private-body", "/final", {"private": PHONE},
                             "{records{phone}}", transport="ws", hook_status=400)
            # Fault observations are separate from the payload-bearing main receipt.
        import hashlib as hook_fault_hashlib
        import os as hook_fault_os
        import threading as hook_fault_threading
        import time as hook_fault_time
        from pathlib import Path as HookFaultPath

        hook_fault_witnesses = []
        hook_fault_report = {
            "schemaVersion": 1,
            "runtimeInfoSha256": hook_fault_hashlib.sha256(
                HookFaultPath(args.runtime_info).read_bytes()
            ).hexdigest(),
            "mainReceipt": "receipt.json",
            "acceptanceRequiresMainReceiptCompleteAndZeroFailures": True,
            "expectedWitnessCount": 16,
            "expectedPositiveControlCount": 18,
            "positiveControlHelpersReturned": 0,
            "serverSupportedSubprotocol": "graphql-transport-ws",
            "protocolEvidence": "pinned server accepts and selects only this subprotocol; valid operation frames are checked by the main receipt",
            "unsupportedLegacySubprotocol": "graphql-ws",
            "notClaimed": ["pre-NDC request/response hook timeout runtime"],
            "cases": hook_fault_witnesses,
        }

        def write_hook_fault_witnesses(complete=False):
            hook_fault_report["complete"] = complete
            hook_fault_report["witnessCount"] = len(hook_fault_witnesses)
            hook_fault_path = HookFaultPath(args.output_dir) / "hook-fault-witnesses.json"
            hook_fault_path.parent.mkdir(parents=True, exist_ok=True)
            hook_fault_fd = hook_fault_os.open(
                hook_fault_path, hook_fault_os.O_CREAT | hook_fault_os.O_TRUNC | hook_fault_os.O_WRONLY,
                0o600,
            )
            with hook_fault_os.fdopen(hook_fault_fd, "w") as hook_fault_file:
                json.dump(hook_fault_report, hook_fault_file, indent=2)

        def hook_fault_case(phase, mode, transport):
            kind = "query" if transport == "http" else "subscription"
            query = "{records{phone}}" if kind == "query" else "subscription {records:recordsStream{phone}}"
            label = f"{transport}-{phase[1:]}-{mode}-{kind}"
            control = {
                "phase": phase, "mode": mode, "hits": 0, "reached_at": None,
                "reached": hook_fault_threading.Event(),
                "returned": hook_fault_threading.Event(),
                "release": hook_fault_threading.Event(),
            }
            witness = {
                "case": label, "transport": transport, "operation": kind,
                "hook": phase[1:], "mode": mode,
                "expectedTerminal": "HTTP_500" if transport == "http" else "WS_ERROR",
                "clientBudgetMs": 20000,
                "guardWitnessPassed": False,
                "safeTerminalAndNoRawCheck": "main replacement_case assertions",
                "restoredPositiveCase": label + "-restored-positive",
                "restoredPositiveHelperReturned": False,
            }
            hook_fault_witnesses.append(witness)
            globals()["_PHONE_ENGINE_HOOK_FAULT"] = control
            started = hook_fault_time.monotonic()
            try:
                # Reuse exact HTTP/error-frame, terminal and no-PHONE assertions.
                replacement_case(
                    label, phase, None, query, transport=transport, kind=kind,
                    hook_status=204, expected_status=500,
                )
                observed = hook_fault_time.monotonic()
                assert control["reached"].is_set(), "fault hook was not reached"
                assert control["hits"] == 1, "fault operation was dispatched again"
                hook_elapsed_ms = (observed - control["reached_at"]) * 1000
                if mode == "timeout":
                    assert not control["returned"].is_set(), "hook completed before the engine deadline"
                    assert 9000 <= hook_elapsed_ms < 20000, "engine deadline was not observed"
                witness["guardWitnessPassed"] = True
            except Exception as hook_fault_error:
                failure_class = type(hook_fault_error).__name__
                witness["failureClass"] = failure_class if failure_class in (
                    "AssertionError", "TimeoutError", "TimeoutExpired", "HTTPError", "URLError",
                ) else "OTHER_ERROR"
                raise
            finally:
                observed = hook_fault_time.monotonic()
                witness["hookReached"] = control["reached"].is_set()
                witness["hookCallCount"] = control["hits"]
                witness["hookReturnedBeforeClientCompletion"] = control["returned"].is_set()
                witness["clientElapsedMs"] = round((observed - started) * 1000, 3)
                witness["hookElapsedMs"] = (
                    round((observed - control["reached_at"]) * 1000, 3)
                    if control["reached_at"] is not None else None
                )
                globals()["_PHONE_ENGINE_HOOK_FAULT"] = None
                control["release"].set()
                stopped = not control["reached"].is_set() or control["returned"].wait(2)
                witness["faultHandlerStopped"] = stopped
                write_hook_fault_witnesses()
                assert stopped, "synthetic fault handler did not stop"
            replacement_case(
                label + "-restored-positive", "/final", safe_data, query,
                transport=transport, kind=kind, expected_type="next",
                expected_body=safe_data,
            )
            witness["restoredPositiveHelperReturned"] = True
            hook_fault_report["positiveControlHelpersReturned"] += 1
            write_hook_fault_witnesses()

        write_hook_fault_witnesses()
        replacement_case(
            "http-hook-faults-positive-control", "/final", safe_data,
            "{records{phone}}", expected_body=safe_data,
        )
        hook_fault_report["positiveControlHelpersReturned"] += 1
        replacement_case(
            "ws-subscription-hook-faults-positive-control", "/final", safe_data,
            "subscription {records:recordsStream{phone}}", transport="ws", kind="subscription",
            expected_type="next", expected_body=safe_data,
        )
        hook_fault_report["positiveControlHelpersReturned"] += 1
        for fault_transport in ("http", "ws"):
            for fault_phase in ("/parse", "/final"):
                for fault_mode in ("status500", "disconnect", "invalid-json", "timeout"):
                    hook_fault_case(fault_phase, fault_mode, fault_transport)
        assert len(hook_fault_witnesses) == 16
        assert len({item["case"] for item in hook_fault_witnesses}) == 16
        assert all(item["guardWitnessPassed"] and item["faultHandlerStopped"] and
                   item["restoredPositiveHelperReturned"] for item in hook_fault_witnesses)
        assert hook_fault_report["positiveControlHelpersReturned"] == 18
        write_hook_fault_witnesses(complete=True)
        report["complete"] = True
    except Exception as failure:
        report["complete"], report["setupOrRunnerFailure"] = False, str(failure)
    finally:
        if created:
            subprocess.run(["docker", "rm", "--force", name], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        if process is not None:
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        server.shutdown()
        server.server_close()
        report["metadataSha256"] = hashlib.sha256(files["open_dd.json"]).hexdigest()
        report["passed"] = sum(r.get("result") == "PASS" for r in results)
        report["failed"] = sum(r.get("result") == "FAIL" for r in results)
        (output / "receipt.json").write_text(json.dumps(report, indent=2) + "\n")
        print(json.dumps({"complete": report.get("complete"), "passed": report["passed"],
                          "failed": report["failed"], "setupOrRunnerFailure": report.get("setupOrRunnerFailure"),
                          "receipt": str(output / "receipt.json")}))
    raise SystemExit(0 if report.get("complete") and not report["failed"] else 1)

if __name__ == "__main__":
    main()
