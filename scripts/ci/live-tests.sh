#!/usr/bin/env bash
# Run every live test of this repository against a Server.
#
#   SERVER_IMAGE=ghcr.io/durable-workflow/server@sha256:... scripts/ci/live-tests.sh
#   DW=/path/to/dw scripts/ci/live-tests.sh
#
# A live test is one with #[ignore] in tests/*.rs. A new file runs without being
# listed here. The files named below need another Server than the default one.
set -euo pipefail
cd "$(dirname "$0")/../.."

port="${PORT:-8080}"
work="$(mktemp -d)"
export DURABLE_WORKFLOW_SERVER_URL="http://127.0.0.1:$port" DURABLE_WORKFLOW_AUTH_TOKEN=live-test-token
export DURABLE_WORKFLOW_LOCAL_ISOLATED=1 DURABLE_WORKFLOW_SESSION_ISOLATED=1 \
  DURABLE_WORKFLOW_STICKY_ISOLATED=1 DURABLE_WORKFLOW_CAPACITY_ISOLATED=1
DURABLE_WORKFLOW_EXPECT_SERVER_VERSION="${SERVER_VERSION:?the version of the Server}"
export DURABLE_WORKFLOW_EXPECT_SERVER_VERSION
server="" proxy="" failed=()

stop_server() {
  if [ -n "$proxy" ]; then kill "$proxy" 2>/dev/null || true; proxy=""; fi
  [ -n "$server" ] || return 0
  if [ -n "${DW:-}" ]; then
    kill "$server" 2>/dev/null || true
    wait "$server" 2>/dev/null || true
    rm -rf "$work/data"
  else
    docker rm --force --volumes "$server" > /dev/null
  fi
  server=""
}
trap 'stop_server; rm -rf "$work"' EXIT

# start_server [NAME=VALUE ...]: an empty Server with these settings.
start_server() {
  stop_server
  if [ -n "${DW:-}" ]; then
    (umask 077; printf '%s\n' "$DURABLE_WORKFLOW_AUTH_TOKEN" > "$work/token")
    env SQLITE_TMPDIR=/dev/shm "$@" "$DW" server:start-dev --port="$port" --data-dir="$work/data" \
      --token-file="$work/token" > "$work/server.log" 2>&1 &
    server=$!
  else
    server="$(docker run --detach --init --memory 512m --publish "127.0.0.1:$port:8080" \
      --env DB_CONNECTION=sqlite --env DW_AUTH_DRIVER=token --env DW_AUTH_TOKEN="$DURABLE_WORKFLOW_AUTH_TOKEN" \
      "${@/#/--env=}" "${SERVER_IMAGE:?or DW}")"
  fi
  curl --fail --silent --retry 60 --retry-delay 1 --retry-all-errors \
    "$DURABLE_WORKFLOW_SERVER_URL/api/ready" > /dev/null
}

# run FILE [ARGUMENTS OF THE TEST PROGRAM ...]
run() {
  local file="$1"; shift
  echo "::group::$file"
  if ! cargo test --locked --features payload-protection --test "$file" -- \
    --ignored --nocapture --test-threads=1 "$@"; then
    failed+=("$file")
    if [ -z "${DW:-}" ]; then docker logs --tail 50 "$server"; else tail -n 50 "$work/server.log"; fi
  fi
  echo "::endgroup::"
}

# Waits for a lease to end, then repairs the run itself, so the Server's own
# repair must stay away.
start_server DW_WORKFLOW_TASK_TIMEOUT=10 DW_V2_TASK_REPAIR_LOOP_THROTTLE_SECONDS=3600
run repair_server

# Needs a small limit for a history transaction.
export DURABLE_WORKFLOW_HISTORY_TRANSACTION_BYTES=65536
start_server DW_V2_LIMIT_HISTORY_TRANSACTION_BYTES="$DURABLE_WORKFLOW_HISTORY_TRANSACTION_BYTES"
run history_limit_server

# Loses acknowledgements on the way back from the Server.
start_server DW_WORKFLOW_TASK_TIMEOUT=10
export DURABLE_WORKFLOW_LOCAL_ACK_PROXY_URL=http://127.0.0.1:3000
DURABLE_WORKFLOW_ACK_UPSTREAM="$DURABLE_WORKFLOW_SERVER_URL" PORT=3000 node scripts/ci/local-activity-ack-proxy.mjs &
proxy=$!
curl --fail --silent --retry 15 --retry-delay 1 --retry-all-errors \
  "$DURABLE_WORKFLOW_LOCAL_ACK_PROXY_URL/__qualification/lost-ack" > /dev/null
run local_activity_server

# Staged patches are off by default, and dw can't turn them on: it doesn't take
# DW_WORKFLOW_TURN_ENROLLMENT. There, only the test without one runs.
if [ -n "${DW:-}" ]; then
  start_server
  run workflow_testing_server published_server_history_export_replays_offline_and_detects_changed_activity
else
  for grouped in false true; do
    start_server DW_WORKFLOW_TURN_ENROLLMENT=true DW_GROUPED_WORKFLOW_TURN_INPUT_AUTHORING="$grouped"
    if [ "$grouped" = true ]; then
      run workflow_testing_server
    else
      run workflow_testing_server a_staged_patch_takes_effect_after_every_kind_of_step
    fi
  done
fi

start_server
for path in tests/*.rs; do
  grep -q '^ *#\[ignore' "$path" || continue
  file="$(basename "$path" .rs)"
  case "$file" in
    repair_server|history_limit_server|local_activity_server|workflow_testing_server) ;;
    *) run "$file" ;;
  esac
done

if [ "${#failed[@]}" -gt 0 ]; then
  echo "failed: ${failed[*]}" >&2
  exit 1
fi
