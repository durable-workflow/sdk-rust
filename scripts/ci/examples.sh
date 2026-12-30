#!/usr/bin/env bash
# Run the examples from start to end, as their texts say, against a Server.
#
#   scripts/ci/examples.sh ghcr.io/durable-workflow/server@sha256:...
#
# A new example has to be added here.
set -euo pipefail
cd "$(dirname "$0")/../.."
image="${1:?the image of the Server}"

# Each of these starts a run, or reads what the ones before it left, and ends by itself.
complete=(hello_world activity_options audit_interceptor local_activities metrics_prometheus sticky_execution
  worker_sessions workflow_pagination workflow_testing)
for example in examples/*.rs; do
  name="$(basename "$example" .rs)"
  case " ${complete[*]} checkpointed_batch condition_search_attributes continue_as_new order parallel_saga " in
    *" $name "*) continue ;;
  esac
  case "$name" in
    first_workflow) ;;          # scripts/ci/quickstart.py runs it
    avro_value_benchmark) ;;    # the job "protocol" runs it
    nexus_cooperation | polyglot_positional_worker | runtime_payloads | worker_latency) ;; # they need a special setup
    *) echo "$example isn't run by $0" >&2; exit 1 ;;
  esac
done

work="$(mktemp -d)" server="" running=()
finish() {
  status=$?
  [ "${#running[@]}" -eq 0 ] || kill "${running[@]}" 2> /dev/null || true
  if [ "$status" -ne 0 ]; then
    tail -n 30 "$work"/*.log >&2 || true
    [ -z "$server" ] || docker logs --tail 30 "$server" >&2 || true
  fi
  [ -z "$server" ] || docker rm --force --volumes "$server" > /dev/null
  rm -rf "$work"
}
trap finish EXIT

# until_logged FILE TEXT: wait up to 90 seconds for this text of a program.
until_logged() {
  for _ in $(seq 180); do
    if grep -qF "$2" "$work/$1.log"; then return; fi
    sleep 0.5
  done
  echo "$1 never printed: $2" >&2; exit 1
}
# start NAME COMMAND...: run a program in the background, with its output in NAME.log.
start() {
  local name="$1"; shift
  "$@" > "$work/$name.log" 2>&1 &
  running+=($!)
}
# api METHOD PATH [BODY]
api() {
  curl --fail-with-body --silent --show-error -X "$1" -H "Authorization: Bearer dev-token" -H "X-Namespace: default" \
    -H "X-Durable-Workflow-Control-Plane-Version: 2" -H "Content-Type: application/json" ${3:+-d "$3"} \
    "$DURABLE_WORKFLOW_SERVER_URL/api/$2"
}
# completes ID: wait up to 90 seconds for this run to complete.
completes() {
  local status=""
  for _ in $(seq 180); do
    status="$(api GET "workflows/$1" | jq -r .status)"
    case "$status" in completed) return ;; failed | cancelled | terminated) break ;; esac
    sleep 0.5
  done
  echo "$1 is $status, not completed" >&2; exit 1
}

cargo build --locked --all-features --examples
bin="${CARGO_TARGET_DIR:-target}/debug/examples"
export DURABLE_WORKFLOW_SERVER_URL=http://localhost:8080 DURABLE_WORKFLOW_TOKEN=dev-token DURABLE_WORKFLOW_AUTH_TOKEN=dev-token
server="$(docker run --detach --publish 127.0.0.1:8080:8080 --env DW_AUTH_TOKEN=dev-token "$image")"
curl --fail --silent --retry 60 --retry-delay 1 --retry-all-errors "$DURABLE_WORKFLOW_SERVER_URL/api/ready" > /dev/null

for example in "${complete[@]}"; do
  echo "== $example"
  timeout 90 "$bin/$example" 2>&1 | tail -n 2
done

echo "== checkpointed_batch"
for failure in before-commit after-commit after-checkpoint; do
  output="$(timeout 90 "$bin/checkpointed_batch" "$work/receipts-$failure" "$failure")"
  echo "$output"
  [[ "$output" == *'"completed":3'* ]]
done

echo "== order: the worker crashes during the wait"
start first "$bin/order"
until_logged first "waits for tasks"
"$bin/order" 1001
until_logged first "Charging for order 1001"
kill -KILL "${running[0]}"
start second "$bin/order"
until_logged second "Shipping order 1001"
if grep -F "Charging" "$work/second.log"; then echo "the order was charged twice" >&2; exit 1; fi

echo "== condition_search_attributes"
start approvals "$bin/condition_search_attributes"
until_logged approvals "waits for tasks"
api POST workflows '{"workflow_id":"approval","workflow_type":"approve-order","task_queue":"approval-workers","input":[]}' > /dev/null
api POST workflows/approval/signal/approve '{"input":[]}' > /dev/null
completes approval
test "$(api GET workflows/approval | jq -r .search_attributes.OrderStatus)" = approved

echo "== continue_as_new"
start batches "$bin/continue_as_new"
until_logged batches "waits for tasks"
api POST workflows '{"workflow_id":"batch","workflow_type":"bounded-batch","task_queue":"batch-workers","input":[0,150]}' > /dev/null
completes batch
test "$(api GET workflows/batch | jq -r .run_number)" = 2

echo "== parallel_saga: the refused trip is undone"
timeout 90 "$bin/parallel_saga" | tee "$work/saga.log"
test "$(grep -E '^trip.cancel' "$work/saga.log" | paste -sd ' ')" = "trip.cancel-hotel trip.cancel-flight"
echo "Every example ran."
