//! sdk-rust#595: a replayed query on a run with cancellation scopes replays
//! the workflow with the scope capability the worker negotiated, and
//! `QueryContext::cancellation_scope_id()` reports a scope history it cannot
//! read instead of returning `None`.

use super::*;

const WORKFLOW: &str = "scope-query";
const OUTER: &str = "01M47MZVM91EK5APNK3F6MQFPR";
const INNER: &str = "01M47MZVMDP91A23HCY5YXK9V2";

/// Native's workflow-task history of a run that opened two nested scopes and
/// waits on a 300 s timer in the inner one (Server #1800). The first five
/// events of `run-inherited-scope-timers.json`.
fn source() -> Value {
    serde_json::from_str(include_str!(
        "../../tests/fixtures/run-inherited-scope-timers.json"
    ))
    .unwrap()
}

fn open_history() -> Vec<Value> {
    source()["history"].as_array().unwrap()[..5].to_vec()
}

fn run_id() -> String {
    source()["task"]["run_id"].as_str().unwrap().to_string()
}

/// The open history, then the inner timer fires, both scopes close and the
/// run waits on a 2 s timer in root.
fn closed_history() -> Vec<Value> {
    let mut history = open_history();
    let scheduled = history[4].clone();
    let mut fired = scheduled.clone();
    fired["id"] = json!("01m47mzw0000000000000fired");
    fired["sequence"] = json!(6);
    fired["event_type"] = json!("TimerFired");
    fired["payload"]
        .as_object_mut()
        .unwrap()
        .remove("cancellation_scope_id");
    fired["payload"]["fired_at"] = json!("2026-10-04T00:05:00.123456Z");
    fired["recorded_at"] = json!("2026-10-04T00:05:00.123456Z");
    let mut root_timer = scheduled;
    root_timer["id"] = json!("01m47mzw000000000000000root");
    root_timer["sequence"] = json!(7);
    root_timer["payload"]["timer_id"] = json!("01m47mzw0000000000000timer");
    root_timer["payload"]["sequence"] = json!(4);
    root_timer["payload"]["delay_seconds"] = json!(2);
    root_timer["payload"]["fire_at"] = json!("2026-10-04T00:05:02.123456Z");
    root_timer["payload"]
        .as_object_mut()
        .unwrap()
        .remove("cancellation_scope_id");
    root_timer["recorded_at"] = json!("2026-10-04T00:05:00.123456Z");
    history.push(fired);
    history.push(root_timer);
    history
}

/// Native 3.65.0 leaves each event's namespace out of query history (Server #1920).
fn without_namespace(history: &[Value]) -> Vec<Value> {
    history
        .iter()
        .cloned()
        .map(|mut event| {
            event.as_object_mut().unwrap().remove("namespace");
            event
        })
        .collect()
}

#[derive(Clone, Debug, Default)]
struct Progress {
    scopes: Vec<String>,
    after_scope: bool,
}

/// A cooperative worker the Server confirmed with `cancellation_scopes` v1.
fn advertised(mut worker: Worker) -> Worker {
    worker.cooperative_registration_confirmed = Arc::new(AtomicBool::new(true));
    *worker.cancellation_scopes.lock().unwrap() =
        Some(cancellation_scope_capability::ScopeCapability::native_v1());
    worker
}

fn worker_in(namespace: &str) -> Worker {
    let client = Client::builder("http://unused.invalid")
        .namespace(namespace)
        .build()
        .unwrap();
    let mut worker = Worker::new(client, "queue").cooperative_cancellation(true);
    worker.register_replayed_workflow(
        WORKFLOW,
        Progress::default,
        |ctx, _input, state| async move {
            let inner_state = state.clone();
            ctx.cancellation_scope(false, move |outer| async move {
                outer
                    .cancellation_scope(false, move |inner| async move {
                        inner_state.update(|progress| {
                            progress.scopes.push(OUTER.into());
                            progress.scopes.push(INNER.into());
                        })?;
                        inner.sleep(Duration::from_secs(300)).await
                    })
                    .await
            })
            .await?;
            state.update(|progress| progress.after_scope = true)?;
            ctx.sleep(Duration::from_secs(2)).await?;
            Ok(json!("done"))
        },
    );
    worker.register_replayed_query::<Progress, _, _>(
        WORKFLOW,
        "progress",
        |ctx, state, _| async move {
            Ok(json!({
                "scopes": state.scopes,
                "after_scope": state.after_scope,
                "waiting_in": ctx.cancellation_scope_id(),
            }))
        },
    );
    worker.register_query(WORKFLOW, "waiting_in", |ctx, _| async move {
        Ok(json!(ctx.cancellation_scope_id()))
    });
    worker.register_update(WORKFLOW, "waiting_in", |ctx, _| async move {
        Ok(json!(ctx.cancellation_scope_id()))
    });
    worker
}

fn scoped_worker() -> Worker {
    advertised(worker_in("sdk-root-scopes"))
}

fn query(name: &str, history: Vec<Value>) -> QueryTask {
    let arguments = fixture_envelope(json!([]));
    serde_json::from_value(json!({
        "query_task_id": format!("query-{name}"),
        "workflow_id": "run-scope-timers",
        "run_id": run_id(),
        "workflow_type": WORKFLOW,
        "query_name": name,
        "payload_codec": DEFAULT_CODEC,
        "workflow_arguments": arguments.clone(),
        "query_arguments": arguments,
        "history_events": history,
        "run_status": "running",
    }))
    .unwrap()
}

fn workflow_task(history: Vec<Value>) -> WorkflowTask {
    serde_json::from_value(json!({
        "task_id": "task-one",
        "workflow_id": "run-scope-timers",
        "run_id": run_id(),
        "workflow_type": WORKFLOW,
        "payload_codec": DEFAULT_CODEC,
        "lease_owner": "original",
        "workflow_task_attempt": 1,
        "history_events": history,
    }))
    .unwrap()
}

#[test]
fn replayed_query_scope_histories_replay_as_workflow_tasks() {
    // The same histories are ones a workflow task accepts, so the query
    // below replays what the worker itself committed.
    let worker = scoped_worker();
    for history in [open_history(), closed_history()] {
        let decision = worker
            .execute_workflow_task_decision(workflow_task(history))
            .expect("the scoped history replays as a workflow task");
        assert!(decision.commands.is_empty(), "{:?}", decision.commands);
        assert!(decision.cancellation_scope_opening.is_none());
    }
}

#[tokio::test]
async fn replayed_query_reads_a_run_with_an_open_scope() {
    let answer = scoped_worker()
        .execute_query_task(query("progress", open_history()))
        .await
        .expect("a replayed query on a run waiting in a scope");
    assert_eq!(
        answer.into_json().unwrap(),
        json!({"scopes": [OUTER, INNER], "after_scope": false, "waiting_in": INNER})
    );
}

#[tokio::test]
async fn replayed_query_reads_a_run_whose_scope_closed() {
    let answer = scoped_worker()
        .execute_query_task(query("progress", closed_history()))
        .await
        .expect("a replayed query on a run whose scopes closed");
    assert_eq!(
        answer.into_json().unwrap(),
        json!({"scopes": [OUTER, INNER], "after_scope": true, "waiting_in": null})
    );
}

#[tokio::test]
async fn replayed_query_without_the_scope_capability_stays_unavailable() {
    // A worker the Server did not confirm with cancellation scopes cannot
    // run the scope body, for a query as for a workflow task.
    let worker = worker_in("sdk-root-scopes");
    let failure = worker
        .execute_query_task(query("progress", open_history()))
        .await
        .expect_err("no scope capability");
    assert_eq!(failure.reason, "query_workflow_state_unavailable");
    assert!(
        failure
            .message
            .contains("cancellation_scope_execution_not_supported"),
        "{}",
        failure.message
    );
    assert!(matches!(
        worker.execute_workflow_task_decision(workflow_task(open_history())),
        Err(Error::CancellationScopeExecutionUnavailable)
    ));
}

#[tokio::test]
async fn query_history_without_namespaces_takes_the_workers_namespace() {
    // Native before Server #1920 sends query history without per-event
    // namespaces. The task was claimed in the worker's namespace.
    let worker = scoped_worker();
    for (history, expected) in [
        (
            open_history(),
            json!({"scopes": [OUTER, INNER], "after_scope": false, "waiting_in": INNER}),
        ),
        (
            closed_history(),
            json!({"scopes": [OUTER, INNER], "after_scope": true, "waiting_in": null}),
        ),
    ] {
        let answer = worker
            .execute_query_task(query("progress", without_namespace(&history)))
            .await
            .expect("query history without namespaces");
        assert_eq!(answer.into_json().unwrap(), expected);
    }
    let waiting_in = worker
        .execute_query_task(query("waiting_in", without_namespace(&open_history())))
        .await
        .expect("snapshot query without namespaces");
    assert_eq!(waiting_in.into_json().unwrap(), json!(INNER));
}

#[tokio::test]
async fn cancellation_scope_id_reports_a_scope_history_it_cannot_read() {
    let worker = scoped_worker();
    // One event names another namespace: the scope history is not canonical.
    let mut history = open_history();
    history[3]["namespace"] = json!("another-namespace");
    let failure = worker
        .execute_query_task(query("waiting_in", history))
        .await
        .expect_err("an unreadable scope history fails the query");
    assert_eq!(failure.reason, "query_workflow_state_unavailable");
    assert_eq!(failure.failure_type, "QueryWorkflowStateUnavailable");
    assert!(
        failure
            .message
            .contains("invalid_cancellation_scope_history"),
        "{}",
        failure.message
    );
    // A readable history still answers.
    let answer = worker
        .execute_query_task(query("waiting_in", open_history()))
        .await
        .expect("a canonical scope history");
    assert_eq!(answer.into_json().unwrap(), json!(INNER));
}

fn update_task(mut history: Vec<Value>) -> WorkflowTask {
    history.push(json!({
        "id": "01m47mzw00000000000000update",
        "sequence": 6,
        "event_type": "UpdateAccepted",
        "namespace": "sdk-root-scopes",
        "payload": {
            "update_id": "update-one",
            "update_name": "waiting_in",
            "arguments": fixture_envelope(json!([])),
        },
        "recorded_at": "2026-10-04T00:00:01.123456Z",
    }));
    let mut task = workflow_task(history);
    task.workflow_update_id = Some("update-one".into());
    task.update_name = Some("waiting_in".into());
    task
}

#[test]
fn an_update_on_an_unreadable_scope_history_fails_its_workflow_task() {
    let worker = scoped_worker();
    let commands = worker
        .execute_workflow_task(update_task(open_history()))
        .expect("an update beside an open scope");
    assert_eq!(commands.len(), 1, "{commands:?}");
    assert_eq!(commands[0]["type"], "complete_update");
    assert_eq!(
        decode_wire_avro_value(&commands[0]["result"], DEFAULT_CODEC)
            .unwrap()
            .into_json()
            .unwrap(),
        json!(INNER)
    );
    // Recording `fail_update` would close the update for good. The history
    // is at fault, so the workflow task fails and is retried instead.
    let mut history = open_history();
    history[3]["namespace"] = json!("another-namespace");
    let error = worker
        .execute_workflow_task(update_task(history))
        .expect_err("an unreadable scope history");
    assert!(
        error
            .to_string()
            .contains("invalid_cancellation_scope_history"),
        "{error}"
    );
}

fn validation(history: Vec<Value>) -> Value {
    json!({
        "task_kind": "update_validation",
        "update_validation_task_id": "validation-one",
        "update_id": "update-one",
        "update_validation_attempt": 1,
        "workflow_id": "run-scope-timers",
        "run_id": run_id(),
        "workflow_type": WORKFLOW,
        "update_name": "waiting_in",
        "update_arguments": fixture_envelope(json!([])),
        "payload_codec": DEFAULT_CODEC,
        "task_queue": "queue",
        "workflow_arguments": fixture_envelope(json!([])),
        "run_status": "running",
        "history_events": history,
    })
}

#[tokio::test]
async fn update_validators_read_scopes_and_report_an_unreadable_history() {
    use crate::update_validation::{UPDATE_VALIDATION_WORKER_FAILED, UPDATE_VALIDATOR_REJECTED};
    for replayed in [false, true] {
        let mut worker = scoped_worker();
        if replayed {
            worker.register_replayed_update_validator::<Progress, _>(
                WORKFLOW,
                "waiting_in",
                |ctx, state, _| match ctx.cancellation_scope_id() {
                    Some(scope) if state.scopes.last() == Some(&scope) => Ok(()),
                    _ => Err(UpdateRejection::new("not waiting in a scope")),
                },
            );
        } else {
            worker.register_update_validator(WORKFLOW, "waiting_in", |ctx, _| {
                match ctx.cancellation_scope_id() {
                    Some(_) => Ok(()),
                    None => Err(UpdateRejection::new("not waiting in a scope")),
                }
            });
        }
        // Native 3.65.0's validation history, without namespaces.
        worker
            .decide_update_validation(validation(without_namespace(&open_history())))
            .await
            .unwrap_or_else(|(reason, rejection)| panic!("{replayed}: {reason} {rejection:?}"));
        let (reason, _) = worker
            .decide_update_validation(validation(closed_history()))
            .await
            .expect_err("the closed run waits in root");
        assert_eq!(reason, UPDATE_VALIDATOR_REJECTED);
        let mut history = open_history();
        history[3]["namespace"] = json!("another-namespace");
        let (reason, rejection) = worker
            .decide_update_validation(validation(history))
            .await
            .expect_err("an unreadable scope history");
        assert_eq!(reason, UPDATE_VALIDATION_WORKER_FAILED, "{rejection:?}");
        assert!(
            format!("{rejection:?}").contains("invalid_cancellation_scope_history"),
            "{rejection:?}"
        );
    }
}

/// Native 3.60.1's history of `tests.rust-scope-update-cancelled`, as its
/// export: a scope waits on a timer, an update cancels the scope, the timer
/// returns the scope's cancellation and the run goes on outside the scope.
fn update_cancelled() -> Value {
    serde_json::from_str(include_str!(
        "../../tests/fixtures/replay-regressions/cancellation-scope-update-cancel-native-v1.json"
    ))
    .unwrap()
}

#[derive(Clone, Debug, Default)]
struct Held {
    scope: Option<String>,
    held: Option<String>,
    after: Option<u64>,
}

#[tokio::test]
async fn replayed_queries_follow_a_scope_through_its_cancellation() {
    const UPDATED: &str = "tests.rust-scope-update-cancelled";
    let source = update_cancelled();
    let run = &source["history_export"]["workflow"];
    let mut worker = worker_in("default");
    worker.register_replayed_workflow(UPDATED, Held::default, |ctx, _, state| async move {
        let scope = ctx.open_cancellation_scope(false).await?;
        let id = scope.id().to_string();
        state.update(|held| held.scope = Some(id))?;
        let held = match scope.context().sleep(Duration::from_secs(3600)).await {
            Err(Error::CancellationScopeRequested(cancelled)) => cancelled
                .context
                .root_context()
                .reason()
                .map(str::to_string),
            other => Some(format!("{other:?}")),
        };
        state.update(|state| state.held = held)?;
        let after: u64 = ctx.side_effect(|| 9)?;
        state.update(|held| held.after = Some(after))?;
        ctx.sleep(Duration::from_secs(1)).await?;
        Ok(json!(after))
    });
    worker.register_replayed_query::<Held, _, _>(UPDATED, "held", |ctx, state, _| async move {
        Ok(json!({
            "scope": state.scope,
            "held": state.held,
            "after": state.after,
            "waiting_in": ctx.cancellation_scope_id(),
        }))
    });
    let worker = advertised(worker);
    let scope = json!("01MA0EESAS4JW5T9K253GRDPAK");
    let stopped = json!("the stop update arrived");
    let events = source["history"].as_array().unwrap();
    for (through, expected) in [
        // The scope's timer is open.
        (
            4,
            json!({"scope": scope, "held": null, "after": null, "waiting_in": scope}),
        ),
        // The update requested the scope's cancellation, and no workflow
        // task has delivered it yet.
        (
            10,
            json!({"scope": scope, "held": null, "after": null, "waiting_in": scope}),
        ),
        // Delivered: the timer returned the scope's cancellation.
        (
            13,
            json!({"scope": scope, "held": stopped, "after": null, "waiting_in": null}),
        ),
        (
            15,
            json!({"scope": scope, "held": stopped, "after": 9, "waiting_in": null}),
        ),
        (
            17,
            json!({"scope": scope, "held": stopped, "after": 9, "waiting_in": null}),
        ),
    ] {
        let arguments = fixture_envelope(json!([]));
        let task: QueryTask = serde_json::from_value(json!({
            "query_task_id": format!("query-{through}"),
            "workflow_id": run["instance_id"],
            "run_id": run["run_id"],
            "workflow_type": UPDATED,
            "query_name": "held",
            "payload_codec": DEFAULT_CODEC,
            "workflow_arguments": arguments.clone(),
            "query_arguments": arguments,
            "history_events": events[..through],
            "run_status": if through == 17 { "completed" } else { "running" },
        }))
        .unwrap();
        let answer = worker
            .execute_query_task(task)
            .await
            .unwrap_or_else(|failure| panic!("through event {through}: {failure:?}"));
        assert_eq!(
            answer.into_json().unwrap(),
            expected,
            "through event {through}"
        );
    }
}
