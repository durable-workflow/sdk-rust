#!/usr/bin/env bash
set -euo pipefail

work_dir=$1
corpus=$2
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
repo=$(cd -- "$here/../../.." && pwd)
mkdir -p -- "$work_dir"
cp -R -- "$here/fixture" "$work_dir/candidate"

python3 - "$work_dir/candidate/Cargo.toml" "$repo" <<'PY'
import json
from pathlib import Path
import sys

manifest, repo = Path(sys.argv[1]), sys.argv[2]
pin = 'durable-workflow = "=5.5.0"'
source = manifest.read_text()
if source.count(pin) != 1:
    raise SystemExit("published fixture dependency pin changed")
manifest.write_text(source.replace(pin, 'durable-workflow = {path = ' + json.dumps(repo) + '}'))
PY

export CARGO_TARGET_DIR="$work_dir/target"
cargo generate-lockfile --manifest-path "$work_dir/candidate/Cargo.toml"
cargo build --locked --jobs 2 --manifest-path "$work_dir/candidate/Cargo.toml"
cp -- "$CARGO_TARGET_DIR/debug/worker-lifecycle-fixture" "$work_dir/candidate-worker"

python3 -I "$here/drain.py" --binary "$work_dir/candidate-worker" --corpus "$corpus" \
  --sdk-artifact "$work_dir/candidate-worker" --sdk-version "source-$(git -C "$repo" rev-parse HEAD)" \
  --provisional-matrix --receipt "$work_dir/candidate.json"
# Check the receipt again with the shared validator's own command line.
python3 -I "$corpus/conformance/lifecycle/check_receipts.py" "$work_dir/candidate.json" --provisional-matrix
