#!/usr/bin/env bash
# Build and identify the exact runtime used by the acceptance suite and publication.
set -euo pipefail
if [[ $# -ne 1 ]]; then
  echo "usage: bash packaging/hohsiang-engine/scripts/build-engine-runtime.sh OUTPUT_DIRECTORY" >&2
  exit 2
fi
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
repo_root="$(git -C "$root" rev-parse --show-toplevel)"
revision="$(git -C "$repo_root" rev-parse HEAD)"
dirty=false
if [[ -n "$(git -C "$repo_root" status --porcelain --untracked-files=normal -- v3 packaging/hohsiang-engine)" ]]; then
  dirty=true
fi
output="$1"
mkdir -p "$output"
output="$(cd "$output" && pwd)"
docker build --platform linux/amd64 --target engine-runtime \
  --build-arg "SOURCE_REVISION=$revision" --build-arg "SOURCE_DIRTY=$dirty" \
  --iidfile "$output/engine-runtime.iid" -f "$root/Dockerfile" "$repo_root"
runtime="$(cat "$output/engine-runtime.iid")"
[[ "$runtime" =~ ^sha256:[0-9a-f]{64}$ ]] || { echo "expected immutable image ID" >&2; exit 1; }
test "$(docker image inspect --format '{{.Os}}/{{.Architecture}}' "$runtime")" = linux/amd64
test "$(docker image inspect --format '{{index .Config.Labels "org.opencontainers.image.revision"}}' "$runtime")" = "$revision"
version="$(docker run --rm "$runtime" --version)"
binary_hash="$(docker run --rm --entrypoint /usr/bin/sha256sum "$runtime" /usr/local/bin/engine)"
python3 - "$root" "$output" "$runtime" "$version" "$binary_hash" "$revision" "$dirty" <<'PY'
import hashlib
import json
from pathlib import Path
import re
import sys

root, output = Path(sys.argv[1]), Path(sys.argv[2])
runtime, version, binary, revision, dirty = sys.argv[3:]
lock_path = root / "engine-source.json"
lock = json.loads(lock_path.read_bytes())
if version != lock["expectedVersion"]:
    raise SystemExit("built engine version does not match the source manifest")
binary_sha = binary.split()[0]
if not re.fullmatch(r"[0-9a-f]{64}", binary_sha):
    raise SystemExit("invalid engine binary hash")
evidence = {
    "schemaVersion": 1,
    "engineImage": runtime,
    "engineImageIdentityKind": "local OCI configuration digest",
    "engineVersion": version,
    "engineBinarySha256": binary_sha,
    "sourceManifestSha256": hashlib.sha256(lock_path.read_bytes()).hexdigest(),
    "source": lock,
    "sourceRepository": "https://github.com/hohsiang-lab/graphql-engine",
    "sourceRevision": revision,
    "sourceCheckoutDirty": dirty == "true",
    "releaseReady": False,
}
(output / "engine-runtime.json").write_text(json.dumps(evidence, indent=2) + "\n")
print(json.dumps(evidence, sort_keys=True))
PY
