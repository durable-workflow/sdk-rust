#!/usr/bin/env bash
# Run the five shared payload decode-recovery cases with a durable-workflow
# release from crates.io, or with a source tree, and a published Native image.
#
#   scripts/acceptance/decode-recovery/run.sh [native-image] [result-dir]
#
# Set either DR_SDK_VERSION, the exact version on crates.io, or DR_SDK_SOURCE,
# the path of a source tree. sdk.txt in the results says which one ran.
# Containers, the network and the Cargo volume are named after DR_PREFIX and
# removed on exit.
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
repo=$(cd "$here/../../.." && pwd)
image=${1:-ghcr.io/durable-workflow/server:3.77.1}
results=${2:-$here/results}
prefix=${DR_PREFIX:-decode-recovery}
rust_image=${DR_RUST_IMAGE:-rust:1.99}
version=${DR_SDK_VERSION:-}
source=${DR_SDK_SOURCE:-}
if [ -n "$version" ] && [ -n "$source" ] || [ -z "$version$source" ]; then
  echo "Set either DR_SDK_VERSION or DR_SDK_SOURCE." >&2
  exit 2
fi
mkdir -p "$results"
work=$(mktemp -d)
trap 'cleanup' EXIT
cleanup() {
  docker rm -f -v "$prefix-server" >/dev/null 2>&1 || true
  docker network rm "$prefix" >/dev/null 2>&1 || true
  docker volume rm "$prefix-external" "$prefix-cargo" >/dev/null 2>&1 || true
  rm -rf "$work"
}
cp -r "$here/fixture" "$work/fixture"
cp "$repo/tests/fixtures/payload-decode-recovery-v1.json" "$work/fixture/"
if [ -n "$version" ]; then
  sed -i "s/^durable-workflow = \"=.*\"/durable-workflow = \"=$version\"/" "$work/fixture/Cargo.toml"
  echo "crates.io durable-workflow $version" > "$results/sdk.txt"
  sdk_mount=()
else
  sed -i 's|^durable-workflow = "=.*"|durable-workflow = { path = "/sdk" }|' "$work/fixture/Cargo.toml"
  echo "test build from source $(git -C "$source" rev-parse HEAD), not a published version" > "$results/sdk.txt"
  sdk_mount=(-v "$source:/sdk:ro")
fi
cat "$results/sdk.txt"
token="dr-$(head -c 12 /dev/urandom | od -An -tx1 | tr -d ' \n')"
docker network create "$prefix" >/dev/null
docker volume create "$prefix-external" >/dev/null
docker volume create "$prefix-cargo" >/dev/null
# Native runs unprivileged; let it write the local external store.
docker run --rm -v "$prefix-external:/external" "$rust_image" chmod 0777 /external
docker run -d --name "$prefix-server" --network "$prefix" \
  -e DB_CONNECTION=sqlite -e DB_DATABASE=/tmp/dw.sqlite -e DW_AUTH_TOKEN="$token" \
  -v "$prefix-external:/external" "$image" >/dev/null
timeout 90 bash -c "until docker logs '$prefix-server' 2>&1 | grep -q listening; do sleep 1; done"
docker image inspect "$image" --format '{{index .RepoDigests 0}}' > "$results/server-image.txt"
in_rust() {
  docker run --rm --network "$prefix" -e CARGO_HOME=/cargo/home -e CARGO_TARGET_DIR=/cargo/target \
    -v "$prefix-cargo:/cargo" -v "$prefix-external:/external" -v "$work/fixture:/src" -w /src "${sdk_mount[@]}" \
    -e DW_ENDPOINT="http://$prefix-server:8080" -e DW_AUTH_TOKEN="$token" \
    -e DR_PREFIX="$prefix-$(date +%s)" -e DR_EXTERNAL_ROOT=/external "$rust_image" "$@"
}
in_rust sh -c 'rustc --version && cargo generate-lockfile -q && cargo test -q --locked --jobs 4 && cargo build -q --locked --jobs 4' > "$results/build.txt"
cp "$work/fixture/Cargo.lock" "$results/Cargo.lock"
status=0
# external_payload runs last: it enables namespace external storage.
for case in ${DR_CASES:-activity_result signal_input update_input child_result external_payload}; do
  if in_rust /cargo/target/debug/decode-recovery-fixture "$case" > "$results/$case.json" 2> "$results/$case.log"; then
    echo "$case: pass"
  else
    echo "$case: FAIL" >&2
    status=1
  fi
done
docker logs "$prefix-server" > "$results/server.log" 2>&1 || true
exit "$status"
