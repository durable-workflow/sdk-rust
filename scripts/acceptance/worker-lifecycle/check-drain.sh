#!/usr/bin/env bash
set -euo pipefail

work_dir=$1
corpus=$2
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
repo=$(cd -- "$here/../../.." && pwd)
# The registry counterfactual keeps the Native release it was recorded on:
# 5.5.0 predates the worker protocol current Native requires.
counterfactual_version=5.5.0
counterfactual_checksum=5ab5feb37be7084d05676d009a94ea5f0cc9ca3763ed20465ac73a614d956513
counterfactual_native=ghcr.io/durable-workflow/server@sha256:c23dd7b7e288fab2c69d04e6e837998d3f4684e4140a02247d8db16aa5097ec0
# The newest published crate runs the provisional matrix beside the source
# candidate. Move it after each release, with the replay corpus pin;
# test_release_pin.py refuses a release prep that leaves it behind.
release_version=6.12.0
release_checksum=3286fa13001a0e75fea40596471ab00ac1f89c2b76ced3d77b5f7ad9269e2d66
mkdir -p -- "$work_dir"
for consumer in published candidate release; do
  cp -R -- "$here/fixture" "$work_dir/$consumer"
done

python3 - "$work_dir" "$repo" "$release_version" <<'PY'
import json
from pathlib import Path
import sys

work_dir, repo, release = Path(sys.argv[1]), sys.argv[2], sys.argv[3]
pin = 'durable-workflow = "=5.5.0"'
for consumer, dependency in (
    ("candidate", 'durable-workflow = {path = ' + json.dumps(repo) + '}'),
    ("release", f'durable-workflow = "={release}"'),
):
    manifest = work_dir / consumer / "Cargo.toml"
    source = manifest.read_text()
    if source.count(pin) != 1:
        raise SystemExit("published fixture dependency pin changed")
    manifest.write_text(source.replace(pin, dependency))
PY

# The consumers share one build cache, but retain different executables from it.
export CARGO_TARGET_DIR="$work_dir/target"
for consumer in published candidate release; do
  cargo generate-lockfile --manifest-path "$work_dir/$consumer/Cargo.toml"
  cargo build --locked --jobs 2 --manifest-path "$work_dir/$consumer/Cargo.toml"
  cp -- "$CARGO_TARGET_DIR/debug/worker-lifecycle-fixture" "$work_dir/$consumer-worker"
done

# Download a registry crate and require that the consumer's lock resolved the
# same bytes.
verify_crate() {
  local consumer=$1 version=$2 checksum=$3
  local crate="$work_dir/durable-workflow-$version.crate"
  curl --fail --silent --show-error --max-time 60 --output "$crate" \
    "https://static.crates.io/crates/durable-workflow/durable-workflow-$version.crate"
  python3 - "$work_dir/$consumer/Cargo.lock" "$crate" "$version" "$checksum" <<'PY'
from hashlib import sha256
from pathlib import Path
import sys
import tomllib

lock, archive = map(Path, sys.argv[1:3])
version, expected = sys.argv[3:5]
packages = tomllib.loads(lock.read_text())["package"]
sdk, = (package for package in packages if package["name"] == "durable-workflow")
if (sdk["version"], sdk["source"], sdk["checksum"], sha256(archive.read_bytes()).hexdigest()) != (
    version, "registry+https://github.com/rust-lang/crates.io-index", expected, expected,
):
    raise SystemExit(f"the {version} fixture did not use the exact reviewed crate")
PY
}
verify_crate published "$counterfactual_version" "$counterfactual_checksum"
verify_crate release "$release_version" "$release_checksum"

if python3 -I "$here/drain.py" --binary "$work_dir/published-worker" --corpus "$corpus" \
  --sdk-artifact "$work_dir/durable-workflow-$counterfactual_version.crate" \
  --sdk-version "$counterfactual_version" --case sigterm_drain --native-image "$counterfactual_native" \
  --receipt "$work_dir/$counterfactual_version.json" >"$work_dir/$counterfactual_version.log" 2>&1; then
  printf '%s\n' "$counterfactual_version counterfactual unexpectedly passed" >&2
  exit 1
fi
grep -F 'sigterm_drain: worker exited 0, durable outcome missing, scheduled retries 1' \
  "$work_dir/$counterfactual_version.log"
python3 -I "$here/drain.py" --binary "$work_dir/candidate-worker" --corpus "$corpus" \
  --sdk-artifact "$work_dir/candidate-worker" --sdk-version "source-$(git -C "$repo" rev-parse HEAD)" \
  --provisional-matrix --receipt "$work_dir/candidate.json"
python3 -I "$here/drain.py" --binary "$work_dir/release-worker" --corpus "$corpus" \
  --sdk-artifact "$work_dir/durable-workflow-$release_version.crate" --sdk-version "$release_version" \
  --provisional-matrix --receipt "$work_dir/$release_version.json"
# Check both receipts again with the shared validator's own command line.
for receipt in candidate "$release_version"; do
  python3 -I "$corpus/conformance/lifecycle/check_receipts.py" "$work_dir/$receipt.json" --provisional-matrix
done
