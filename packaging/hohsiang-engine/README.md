# Hohsiang Hasura Engine

This package builds the patched Rust V3 engine from this repository's `v3/`
source and publishes it as `devhohing/hasura-engine` for Linux/AMD64.
The release Dockerfile preserves the original Rust, base-image and Debian
snapshot pins. It checks the fork's Cargo.lock (tracing-util also uses the
already locked reqwest and tonic); engine-source.json retains the upstream checksum.

## Invoice join diagnostics (off by default)

### Meteroid only (additional OTLP/gRPC destination)

Requires both `HOHSIANG_INVOICE_METEROID_OTLP_ENDPOINT` (nonblank) and
`HOHSIANG_INVOICE_DIAGNOSTICS_VERSION=v1`. Leave `HOHSIANG_INVOICE_DIAGNOSTICS_ONLY`
unset. Startup rejects simultaneous active modes and identical OTLP origins;
this cannot detect aliases, proxies or shared storage. Verify isolation separately.
Ordinary tracing remains enabled as configured and may contain sensitive data.
Never route it to the diagnostic destination. The dedicated exporter sends no
custom gRPC metadata, including `OTEL_EXPORTER_OTLP_HEADERS` and
`OTEL_EXPORTER_OTLP_TRACES_HEADERS`. Only the marked join's existing
`send_request` and `query_post` are projected there, with fixed service name
`engine-meteroid-diagnostics`, original IDs and timing, and only the receipt
fields below. No plugin projection, Final marker or Final context repair.
The marker is restricted to the first POST; a receipt after redirect describes
the resulting response, not the first redirect status. Export failure is not
an application error. Remove the dedicated endpoint and version and restart to
turn off; verify all replicas and queues. Test both sinks before any use.

No live provenance is established: independently verify original header presence
survives ingress, the caller cannot supply context on the connector path and
no alternate route reaches the receiver. Keep off without that evidence and
explicit activation approval. The marker does not authenticate services.

### Legacy exclusive mode

`HOHSIANG_INVOICE_DIAGNOSTICS_ONLY=true` **replaces** ordinary trace export for
this process. Use only in a separately approved isolated window, with an
explicit trusted OTLP endpoint, fixed service name and stdout tracing off.
Ordinary tracing can include raw requests and connector errors; do not mirror
it to a diagnostic receiver. The exclusive processor retains only fixed local
GraphQL ancestry and POST/send spans, without baggage, events, status text or
links. Requests carrying trace context or baggage are excluded, not re-rooted.

`X-Ngo-Invoice-Diag` is reserved, not authentication. GraphQL ingress checks
original context (including any occurrence of this header) before stripping it.
ONLY alone sends no signal. With `HOHSIANG_INVOICE_DIAGNOSTICS_VERSION=v1`
also set, only a recording, sampled local root can mark the resolved join below
or the independent synchronous `phone-policy-final` call, even on join error.
Each first POST gets exactly `v1:meteroid:<traceparent>` or `v1:final:<traceparent>`
using that send or plugin span. Redirects continue without this header. Never
configure it in metadata, log it, forward it, or use it to grant access.

Keep off unless separately approved: stop legacy outputs first, pin and verify
both API consumers (default off) and Engine on every replica, verify an exclusive
trusted route without redirects or context removal, and verify collector isolation
and rollback. The switch does not detect mixed deployments. On drift stop both
outputs, drain queues and disable the switches before reverting. Missing evidence
is not proof a request was absent.

### Receipt and offline checks (both modes)

Only the resolved `app.GetMeteroidInvoice` remote join on `app.meteroid`
(`get_invoice`, v0.2, one variable set, no request rewrite) adds two fields to
`query_post`: received `http.response.status_code` (integer, omitted without
response) and `error.type=invoice.<media>.<result>`. Media is json, other,
missing, unknown or none (no response). Results: ok, ndc_error (decoded error
envelope), invalid_error (unreadable/invalid error envelope), json, schema,
limit, transport or unknown. These describe the NDC client, not upstream cause.
Use the unique existing `send_request` child and its downstream parentage;
missing, ambiguous, incomplete or mixed-version evidence is UNKNOWN. Do not
infer by order. No new timeout, retry, connector call or response change.
On leakage or ambiguity stop collection, isolate the sink and restore the
previous approved configuration/image together; verify queues and revisions.

Loopback regression (Python 3.12 with grpcio and opentelemetry-proto):
`python packaging/hohsiang-engine/scripts/test-invoice-join.py v3/target/debug/engine [baseline-binary]`.
The collector deliberately rejects an export. No real credentials or services.

## Migration

The engine patch, build tools, acceptance suite, and dependency notices were
migrated from [`hohsiang-lab/hasura-engine`](https://github.com/hohsiang-lab/hasura-engine)
at commit `cdb04a423d0ed482416cda3ff66fbb9f331e637e`.
The patch is now applied directly to the 15 affected files under `v3/crates/`.
It implements conditional GraphQL directives and preserves the hook hardening
and HTTP/WebSocket behavior verified by the original acceptance suite.

`engine-source.json` and `patches/conditional-directives.patch` retain the
original upstream revision and patch hash as migration evidence. The Dockerfile
copies this checkout's source; it does not download or reapply the old patch.
Future engine changes belong in `v3/`. The original version string remains
`engine ngo1171-e2fe50dc-6d5b4cee` for compatibility with the acceptance suite.

The built image also records its actual checkout revision in the OCI label
`org.opencontainers.image.revision`. The build receipt records `sourceRevision`,
`sourceCheckoutDirty`, the binary hash, and the immutable local image ID.
Publication records the independently verified Docker Hub digest. These fields
distinguish current builds from the original patch provenance.

## Build and test locally

Use a Linux/AMD64 host with Docker, Git, Python 3, and Node.js 22. From the
repository root:

```bash
bash packaging/hohsiang-engine/scripts/build-engine-runtime.sh /tmp/engine-runtime
python3 packaging/hohsiang-engine/scripts/test-engine-directives.py \
  --runtime-info /tmp/engine-runtime/engine-runtime.json \
  --output-dir /tmp/engine-runtime/tests \
  --node node
```

The build runs `cargo test --locked -p lang-graphql` and compiles the release
engine with two Cargo jobs. The acceptance suite runs the exact local image ID
and uses synthetic fixtures. It checks 140 HTTP/WebSocket cases, 16 hook fault
witnesses, and 18 positive-control helpers. It does not need a product database
or product metadata. The tests use host networking on Linux.

The package's `Dockerfile.dockerignore` limits the repository-root context to
the V3 source and this package, excluding build output and local dependency
directories. Keep the output directory outside the repository.

## GitHub Actions and Docker Hub

[The workflow](../../.github/workflows/hohsiang-engine.yml) uses GitHub-hosted
`ubuntu-24.04` runners. Configure these repository or organization Actions secrets:

| Secret | Value |
| --- | --- |
| `DOCKER_HUB_USERNAME` | Docker Hub account allowed to push `devhohing/hasura-engine` |
| `DOCKER_HUB_TOKEN` | Access token with write permission for that image repository |

| Trigger | Behavior |
| --- | --- |
| Pull request to `master` affecting V3, this package, or the workflow | Build, test, and verify notices; no registry login or publication |
| Push to `master` affecting those paths | Build, test, then publish `sha-<full Git commit SHA>` |
| Manual run, `publish=false` (default) | Build and test only |
| Manual run, `publish=true` | Build, test, and publish the selected revision's commit tag |

Publication is limited to `hohsiang-lab/graphql-engine`. Each publish tags the
tested image ID, pushes it, pulls the resulting registry digest, and compares
the pulled image ID with the tested image. It updates `latest` only when the
run is on `master` and the remote `master` still points to the built commit.
Manual publication from another branch produces only its commit tag.

The `engine-validation-<commit>` artifact contains the runtime receipt,
acceptance results, hook fault witnesses, runtime package inventory, and push
logs when publication runs. `publicationVerified` reports registry verification;
the inherited `releaseReady=false` field is not changed into a legal or
deployment approval. This workflow publishes the runtime image only and does
not update application deployments.

## Dependency notices

The image includes the engine license, Rust dependency inventory and collected
license texts, Debian package inventory, and Debian copyright texts in
`/usr/local/share/engine-licenses/`. CI compares the installed Debian package
inventory with the recorded inventory before publication.

The notices retain the original review's limitations: `partition_eithers 0.1.0`
declares MIT but its license text was missing, and the collected evidence did
not establish explicit licenses for `ndc-models 0.1.7` and `0.2.12`. The Rust
inventory is a conservative dependency closure, not an exact linked-object
SBOM. These records do not assert that redistribution review is complete.
See [compliance/README.md](compliance/README.md).