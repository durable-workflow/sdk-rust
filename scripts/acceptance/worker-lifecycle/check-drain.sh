#!/usr/bin/env bash
set -euo pipefail

work_dir=$1
corpus=$2
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
repo=$(cd -- "$here/../../.." && pwd)
mkdir -p -- "$work_dir"
cp -R -- "$here/fixture" "$work_dir/published"
cp -R -- "$here/fixture" "$work_dir/candidate"

python3 - "$work_dir/candidate/Cargo.toml" "$repo" <<'PY'
import json
from pathlib import Path
import sys

manifest = Path(sys.argv[1])
pin = 'durable-workflow = "=5.5.0"'
source = manifest.read_text()
if source.count(pin) != 1:
    raise SystemExit("published fixture dependency pin changed")
manifest.write_text(source.replace(pin, 'durable-workflow = {path = ' + json.dumps(sys.argv[2]) + '}'))
PY

# Both consumers use one build cache, but retain different executables from it.
export CARGO_TARGET_DIR="$work_dir/target"
for consumer in published candidate; do
  cargo generate-lockfile --manifest-path "$work_dir/$consumer/Cargo.toml"
  cargo build --locked --jobs 2 --manifest-path "$work_dir/$consumer/Cargo.toml"
  cp -- "$CARGO_TARGET_DIR/debug/worker-lifecycle-fixture" "$work_dir/$consumer-worker"
done

crate="$work_dir/durable-workflow-5.5.0.crate"
curl --fail --silent --show-error --max-time 60 --output "$crate" \
  https://static.crates.io/crates/durable-workflow/durable-workflow-5.5.0.crate
python3 - "$work_dir/published/Cargo.lock" "$crate" <<'PY'
from hashlib import sha256
from pathlib import Path
import sys
import tomllib

expected = "5ab5feb37be7084d05676d009a94ea5f0cc9ca3763ed20465ac73a614d956513"
lock, archive = map(Path, sys.argv[1:3])
packages = tomllib.loads(lock.read_text())["package"]
sdk, = (package for package in packages if package["name"] == "durable-workflow")
if (sdk["version"], sdk["source"], sdk["checksum"], sha256(archive.read_bytes()).hexdigest()) != (
    "5.5.0", "registry+https://github.com/rust-lang/crates.io-index", expected, expected,
):
    raise SystemExit("published fixture did not use the exact reviewed crate")
PY

if python3 -I "$here/drain.py" --binary "$work_dir/published-worker" --corpus "$corpus" \
  --sdk-artifact "$crate" --sdk-version 5.5.0 --case sigterm_drain \
  --receipt "$work_dir/5.5.0.json" >"$work_dir/5.5.0.log" 2>&1; then
  printf '%s\n' "5.5.0 counterfactual unexpectedly passed" >&2
  exit 1
fi
grep -F 'sigterm_drain: worker exited 0, durable outcome missing, scheduled retries 1' "$work_dir/5.5.0.log"
python3 -I "$here/drain.py" --binary "$work_dir/candidate-worker" --corpus "$corpus" \
  --sdk-artifact "$work_dir/candidate-worker" --sdk-version "source-$(git -C "$repo" rev-parse HEAD)" \
  --full-matrix --receipt "$work_dir/candidate.json"
