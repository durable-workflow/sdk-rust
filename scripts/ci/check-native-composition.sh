#!/usr/bin/env bash
set -euo pipefail

composition_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)"
composition_manifest="$composition_root/tests/native-composition/Cargo.toml"

# A host that also depends on the native Server library and its newer official
# Avro crate must resolve and compile both Avro versions beside the SDK.
cargo check --manifest-path "$composition_manifest"
echo "modern native composition builds"
