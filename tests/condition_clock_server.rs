//! The condition wait resolution clock (durable-workflow/.github#525) against
//! an isolated Native Server that implements server#1424.
//!
//! A marked condition wait, reopened by a false wake, is satisfied on a cold
//! replacement Worker. The read after the wait on that first execution, every
//! later replay, and an offline replay of the export all equal the recorded
//! `resolved_at`. A raw lease shows the Server's side of the contract: a
//! completion without the confirmation is refused, while `fail_workflow`
//! closes the run with no satisfaction.
use durable_workflow::{
    encode_payload, json,
    testing::{WorkflowEnvironment, WorkflowHistory},
    Client, ConditionWaitOptions, PayloadEnvelope, RawRequest, Value, Worker,
    WorkflowResultOptions,
};
use std::time::Duration;

const WORKFLOW: &str = "condition-resolution-clock";
const CAPABILITY: &str = "condition_wait_resolution_clock";
const SCHEMA: &str = "durable-workflow.condition-wait-resolution-clock/v1";

fn client() -> Client {
    Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()))
        .build()
        .unwrap()
}

fn isolated() {
    assert_eq!(
        std::env::var("DURABLE_WORKFLOW_LOCAL_ISOLATED").as_deref(),
        Ok("1")
    );
}

/// A fresh Worker with its own Client, as a replacement process would build.
fn worker(queue: &str) -> Worker {
    let mut worker = Worker::new(client(), queue).poll_timeout(Duration::from_millis(10));
    worker.register_workflow(WORKFLOW, |ctx, _| async move {
        let before = ctx.replay_now().ok().map(|time| time.to_string());
        let reads = ctx.clone();
        ctx.wait_condition(
            ConditionWaitOptions::new("approved", "sha256:approved-v1"),
            move || Ok(!reads.signals("approve")?.is_empty()),
        )
        .await?;
        let after = ctx.replay_now().ok().map(|time| time.to_string());
        // The confirming task records what its first execution read; every
        // later replay recomputes `after` from history.
        let recorded = after.clone();
        let first: Option<String> = ctx.side_effect(move || recorded)?;
        ctx.sleep(Duration::from_secs(1)).await?;
        Ok(json!({"before": before, "first": first, "replayed": after}))
    });
    worker
        .declare_workflow_signals(WORKFLOW, &["approve", "noise"])
        .unwrap();
    worker
}

fn events(export: &Value) -> Vec<&Value> {
    export["history_events"]
        .as_array()
        .into_iter()
        .flatten()
        .collect()
}

fn kind(event: &Value) -> &str {
    event["event_type"]
        .as_str()
        .or_else(|| event["type"].as_str())
        .unwrap_or_default()
}

fn of_kind<'a>(export: &'a Value, wanted: &str) -> Vec<&'a Value> {
    events(export)
        .into_iter()
        .filter(|event| kind(event) == wanted)
        .collect()
}

/// Run `worker` until the run's history has `count` events of `wanted`.
async fn run_until_recorded(
    worker: &Worker,
    workflow_id: &str,
    run_id: &str,
    wanted: &'static str,
    count: usize,
) {
    let watcher = client();
    let (workflow_id, run_id) = (workflow_id.to_string(), run_id.to_string());
    tokio::time::timeout(
        Duration::from_secs(45),
        worker.run_until(async move {
            loop {
                let export = watcher
                    .export_workflow_history(&workflow_id, &run_id)
                    .await
                    .unwrap();
                if of_kind(&export, wanted).len() >= count {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }),
    )
    .await
    .unwrap()
    .unwrap();
}

#[tokio::test]
#[ignore = "requires an isolated Native Server with server#1424"]
async fn confirmed_resolution_clock_is_identical_across_replacement_and_offline_replay() {
    isolated();
    let client = client();
    let queue = format!("rust-condition-clock-{}", durable_workflow::Uuid::new_v4());
    let first_worker = worker(&queue);
    first_worker.register().await.unwrap();
    let handle = client
        .start_workflow(WORKFLOW, &queue, &queue, json!([]))
        .await
        .unwrap();
    let run_id = handle.run_id.clone().unwrap();
    let workflow_id = handle.workflow_id.clone();

    // The first Worker opens the marked wait. A false wake then reopens the
    // same occurrence, which needs no confirmation; Native keeps the open
    // physical wait, so the wake records only its signal.
    run_until_recorded(
        &first_worker,
        &workflow_id,
        &run_id,
        "ConditionWaitOpened",
        1,
    )
    .await;
    handle.signal("noise", json!([])).await.unwrap();
    run_until_recorded(&first_worker, &workflow_id, &run_id, "SignalApplied", 1).await;
    drop(first_worker);

    // The satisfying signal arrives while no Worker runs. The replacement
    // replays from the start, confirms the wait and reads the candidate.
    handle.signal("approve", json!(["Ada"])).await.unwrap();
    let replacement = worker(&queue);
    replacement.register().await.unwrap();
    let watcher = handle.clone();
    tokio::time::timeout(
        Duration::from_secs(45),
        replacement.run_until(async move {
            loop {
                if watcher.describe().await.unwrap().is_terminal() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }),
    )
    .await
    .unwrap()
    .unwrap();
    let result = handle
        .result(WorkflowResultOptions::default())
        .await
        .unwrap();

    let export = client
        .export_workflow_history(&workflow_id, &run_id)
        .await
        .unwrap();
    let openings = of_kind(&export, "ConditionWaitOpened");
    assert!(!openings.is_empty(), "{export}");
    for opening in &openings {
        assert_eq!(
            opening["payload"]["condition_wait_resolution_clock_policy"], "task_start_v1",
            "{export}"
        );
    }
    let satisfied = of_kind(&export, "ConditionWaitSatisfied");
    assert_eq!(satisfied.len(), 1, "{export}");
    let clock = &satisfied[0]["payload"]["condition_wait_resolution_clock"];
    assert_eq!(clock["schema"], SCHEMA, "{export}");
    assert_eq!(
        satisfied[0]["payload"]["condition_wait_id"],
        openings.last().unwrap()["payload"]["condition_wait_id"],
        "the confirmation names the open physical wait"
    );
    let resolved = clock["resolved_at"].as_str().unwrap().to_string();
    assert!(result["before"].is_string(), "{result}");
    let instant = |value: &Value| {
        value
            .as_str()
            .map(|text| text.parse::<jiff::Timestamp>().unwrap())
    };
    let resolved_at = instant(&json!(resolved));
    assert_ne!(instant(&result["before"]), resolved_at, "{result}");
    assert_eq!(instant(&result["first"]), resolved_at, "{result}");
    assert_eq!(instant(&result["replayed"]), resolved_at, "{result}");

    // An export omits the entry carrier its workflow tasks had. Supply the
    // run's start, which the live first execution read at entry.
    let started = instant(&result["before"]).unwrap();
    let carrier = json!({"schema":"durable-workflow.worker-replay-clock/v1","workflow_run_id":run_id,
        "started_at":format!("{}.{:06}Z", started.strftime("%Y-%m-%dT%H:%M:%S"), started.subsec_microsecond()),
        "source":"run_started_at"});
    let history = WorkflowHistory::from_export(export.clone())
        .unwrap()
        .replay_clock(carrier)
        .unwrap();
    let report = WorkflowEnvironment::from_worker(worker(&queue))
        .replay(&history)
        .unwrap();
    assert!(report.completed);
    let completion = report
        .commands
        .iter()
        .find(|command| command["type"] == "complete_workflow")
        .unwrap();
    let envelope: PayloadEnvelope = serde_json::from_value(completion["result"].clone()).unwrap();
    assert_eq!(
        durable_workflow::decode_payload::<Value>(&envelope).unwrap(),
        result
    );
    println!(
        "PASS: condition resolution clock {resolved} read identically on the confirming \
         replacement, on replay and offline; the false wake reopened without confirmation"
    );
}

async fn worker_request(client: &Client, segments: &[&str], body: Value) -> (u16, Value) {
    let response = client
        .worker_plane_request(
            RawRequest::post(segments.iter().copied())
                .protocol_version("1.20")
                .json(body),
        )
        .await
        .unwrap();
    (response.status(), response.json().unwrap())
}

async fn lease(client: &Client, worker_id: &str, queue: &str) -> Value {
    for _ in 0..50 {
        let (status, body) = worker_request(
            client,
            &["worker", "workflow-tasks", "poll"],
            json!({"worker_id":worker_id,"task_queue":queue,"timeout_seconds":1,
                "poll_request_id":durable_workflow::Uuid::new_v4().to_string()}),
        )
        .await;
        assert_eq!(status, 200, "{body}");
        if body["task"].is_object() {
            return body["task"].clone();
        }
    }
    panic!("no workflow task was leased");
}

async fn complete(client: &Client, task: &Value, commands: Value) -> (u16, Value) {
    let task_id = task["task_id"].as_str().unwrap();
    worker_request(
        client,
        &["worker", "workflow-tasks", task_id, "complete"],
        json!({"lease_owner":task["lease_owner"],
            "workflow_task_attempt":task["workflow_task_attempt"],"commands":commands}),
    )
    .await
}

#[tokio::test]
#[ignore = "requires an isolated Native Server with server#1424"]
async fn unconfirmed_marked_wake_refuses_completion_and_may_fail_the_run() {
    isolated();
    let client = client();
    let queue = format!(
        "rust-condition-clock-raw-{}",
        durable_workflow::Uuid::new_v4()
    );
    let worker_id = format!("raw-{queue}");
    let registered = worker(&queue).worker_id(worker_id.clone());
    registered.register().await.unwrap();
    let handle = client
        .start_workflow(WORKFLOW, &queue, &queue, json!([]))
        .await
        .unwrap();
    let run_id = handle.run_id.clone().unwrap();

    let start = lease(&client, &worker_id, &queue).await;
    assert_eq!(
        start["condition_wait_resolution_clock_authoring"], true,
        "a capable lease may author the policy: {start}"
    );
    let (status, body) = complete(
        &client,
        &start,
        json!([{"type":"open_condition_wait","condition_wait_occurrence_id":"rust:condition-wait:0",
            "condition_key":"approved","condition_definition_fingerprint":"sha256:approved-v1",
            "condition_wait_resolution_clock_policy":"task_start_v1"}]),
    )
    .await;
    assert_eq!(status, 200, "{body}");

    handle.signal("approve", json!(["Ada"])).await.unwrap();
    let wake = lease(&client, &worker_id, &queue).await;
    let export = client
        .export_workflow_history(&handle.workflow_id, &run_id)
        .await
        .unwrap();
    let wait_id =
        of_kind(&export, "ConditionWaitOpened")[0]["payload"]["condition_wait_id"].clone();
    assert_eq!(wake["resume_source_kind"], "workflow_signal", "{wake}");
    assert_eq!(
        wake["condition_wait_resolution_clock_wait_id"], wait_id,
        "{wake}"
    );
    assert_eq!(
        wake["condition_wait_resolution_clock"]["schema"], SCHEMA,
        "{wake}"
    );

    // A successful close without the confirmation is refused.
    let result = serde_json::to_value(encode_payload(&json!("done"), "avro").unwrap()).unwrap();
    let (status, body) = complete(
        &client,
        &wake,
        json!([{"type":"complete_workflow","result":result}]),
    )
    .await;
    assert_eq!(status, 409, "{body}");
    assert_eq!(
        body["reason"], "condition_wait_resolution_clock_confirmation_required",
        "{body}"
    );

    // A terminal failure needs none and records no satisfaction.
    let (status, body) = complete(
        &client,
        &wake,
        json!([{"type":"fail_workflow","message":"declined before confirming",
            "exception_type":"Declined"}]),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    let description = handle.describe().await.unwrap();
    assert!(description.is_terminal(), "{description:?}");
    let export = client
        .export_workflow_history(&handle.workflow_id, &run_id)
        .await
        .unwrap();
    assert!(
        of_kind(&export, "ConditionWaitSatisfied").is_empty(),
        "{export}"
    );
    assert_eq!(of_kind(&export, "WorkflowFailed").len(), 1, "{export}");

    // The registration carried the capability the lease relied on.
    let workers = client
        .control_plane_request(RawRequest::get(["workers", worker_id.as_str()]))
        .await
        .unwrap()
        .json()
        .unwrap();
    assert!(
        workers.to_string().contains(CAPABILITY),
        "registered capabilities: {workers}"
    );
    println!(
        "PASS: an unconfirmed marked wake was refused completion with \
         condition_wait_resolution_clock_confirmation_required and closed by fail_workflow"
    );
}
