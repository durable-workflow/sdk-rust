//! server#2054: a scope that the workflow cancels goes on, however late its
//! cancellation is delivered. The histories come from a real Server. What
//! follows them is played as Server 3.79.0 is to answer.

use super::*;
use crate::wire_time::Rfc3339Micros;

const TASK: &str = "/api/worker/workflow-tasks/late";
const YEAR: Duration = Duration::from_secs(365 * 86_400);
/// The date of the recorded requests: 30 seconds after them.
const OLD_DATE: Duration = Duration::from_secs(30);

fn recorded(name: &str) -> Vec<Value> {
    let histories: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/late-scope-delivery.json"
    ))
    .unwrap();
    let mut events = histories[name].as_array().unwrap().clone();
    for event in &mut events {
        event["event_type"] = event["type"].take();
        event.as_object_mut().unwrap().remove("type");
        event["timestamp"] = event["recorded_at"].clone();
        event["namespace"] = json!("default");
    }
    events
}

fn position(events: &[Value], kind: &str) -> usize {
    let found = events.iter().position(|event| event["event_type"] == kind);
    found.unwrap_or_else(|| panic!("no {kind}"))
}

/// `passed` after the scope was cancelled.
fn at(events: &[Value], passed: Duration) -> Value {
    let request = &events[position(events, "CancellationScopeRequested")]["timestamp"];
    let time: jiff::Timestamp = request.as_str().unwrap().parse().unwrap();
    json!((time + passed).to_rfc3339_micros())
}

fn append(events: &mut Vec<Value>, kind: &str, passed: Duration, payload: Value) {
    let time = at(events, passed);
    events.push(
        json!({"id": format!("late-{kind}"), "sequence": events.len() + 1, "event_type": kind,
        "timestamp": time, "recorded_at": time, "namespace": "default", "payload": payload}),
    );
}

/// The same history, with the date that Server 3.79.0 writes.
fn with_far_date(events: Vec<Value>) -> Vec<Value> {
    let request = &events[position(&events, "CancellationScopeRequested")]["payload"];
    let old = &request["cancellation"]["lineage"][0]["cleanup_deadline_at"];
    let (old, far) = (old.to_string(), at(&events, YEAR).to_string());
    serde_json::from_str(&json!(events).to_string().replace(&old, &far)).unwrap()
}

/// What the Server holds before the cancellation arrives.
fn before(case: &str) -> Vec<Value> {
    match case {
        "/before-deliver" => recorded("before_deliver"),
        "/new-run" | "/without-field" | "/slow-stop" => with_far_date(recorded("before_prepare")),
        _ => recorded("before_prepare"),
    }
}

/// The history with the delivery. A run that stood still gets its delivery
/// after a minute, a new one after a second.
fn after(case: &str, delivered: bool) -> Vec<Value> {
    let mut events = before(case);
    let stood_still = case.starts_with("/before");
    let start = Duration::from_secs(if stood_still { 60 } else { 1 });
    let asked = &events[position(&events, "CancellationScopeRequested")]["payload"];
    let (cancellation, scope, request) = (
        asked["cancellation"].clone(),
        asked["scope_id"].clone(),
        asked["request_id"].clone(),
    );
    let boundary = json!({"scope_id": scope, "request_id": request, "cancellation": cancellation,
        "authority_deadline_at": cancellation["lineage"][0]["cleanup_deadline_at"],
        "workflow_run_id": events[0]["payload"]["workflow_run_id"], "sequence": 2, "sequence_span": 1,
        "call_kind": "timer", "operation_sequence": null, "operation_sequence_span": 1});
    if case != "/before-deliver" {
        let mut prepared = boundary.clone();
        prepared["schema"] = json!("durable-workflow.cancellation-scope-preparation/v5");
        prepared["descendant_members"] = json!([]);
        let history: Vec<HistoryEvent> = serde_json::from_value(json!(events)).unwrap();
        let [scope, run] = ["scope_id", "workflow_run_id"].map(|id| boundary[id].as_str().unwrap());
        for field in [
            "activity_members",
            "child_members",
            "timer_members",
            "wait_members",
        ] {
            prepared[field] =
                crate::cancellation_scope_history::members_from_prefix(field, &history, scope, run)
                    .unwrap();
        }
        append(
            &mut events,
            "CancellationScopeDeliveryPrepared",
            start,
            prepared,
        );
    }
    if delivered {
        let mut payload = boundary;
        payload["schema"] = json!("durable-workflow.cancellation-scope-delivery/v1");
        payload["preparation_history_event_id"] =
            events[position(&events, "CancellationScopeDeliveryPrepared")]["id"].clone();
        // Only the delivery names the end of the cleanup time here: a prepared
        // local activity can record the preparation without asking for it.
        if case != "/without-field" {
            // The time is counted from the preparation.
            payload["cleanup_ends_at"] = match case {
                "/before-deliver" => at(&events, OLD_DATE),
                _ => at(&events, start + OLD_DATE),
            };
        }
        let timer = events[position(&events, "TimerScheduled")]["payload"].clone();
        append(
            &mut events,
            "TimerCancelled",
            start,
            json!({"sequence": 2, "timer_id": timer["timer_id"],
            "delay_seconds": timer["delay_seconds"], "cancellation_scope_id": timer["cancellation_scope_id"]}),
        );
        append(&mut events, "CancellationScopeDelivered", start, payload);
    }
    events
}

fn server(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
    let slash = path[1..].find('/')? + 1;
    let (case, path) = path.split_at(slash);
    let ok = |value: Value| Some(("200 OK", value.to_string()));
    match path.strip_prefix(TASK) {
        None if path.ends_with("/poll") && (number > 1 || !path.contains("workflow-tasks")) => {
            return ok(json!({"protocol_version": "1.20", "task": null}));
        }
        None if path.ends_with("/poll") => {
            let events = before(case);
            let start = &events[0]["payload"];
            return ok(
                json!({"protocol_version": "1.20", "task": {"task_id": "late", "workflow_type": "late-scope",
                "workflow_id": start["workflow_instance_id"], "run_id": start["workflow_run_id"],
                "lease_owner": "late", "workflow_task_attempt": 3, "payload_codec": "avro",
                "arguments": start["command"]["payload"], "history_events": events}}),
            );
        }
        Some("/cancellation-scopes/prepare") if case == "/refused" => {
            return Some((
                "409 Conflict",
                json!({"reason": "cancellation_scope_authority_expired",
                "message": "The scope authority expired."})
                .to_string(),
            ));
        }
        Some(step @ ("/cancellation-scopes/prepare" | "/cancellation-scopes/deliver")) => {
            let delivering = step.ends_with("deliver");
            let events = after(case, delivering);
            let prepared = &events[position(&events, "CancellationScopeDeliveryPrepared")];
            let mut reply = prepared["payload"].clone();
            let sent: Value = serde_json::from_str(body).unwrap();
            reply["namespace"] = json!("default");
            reply["workflow_instance_id"] = events[0]["payload"]["workflow_instance_id"].clone();
            for field in ["lease_owner", "workflow_task_attempt"] {
                reply[field] = sent[field].clone();
            }
            for (field, value) in [
                ("task_id", json!("late")),
                ("prepared", json!(true)),
                ("delivered", json!(delivering)),
                ("claim_released", json!(false)),
                ("created_task_ids", json!([])),
                ("reason", Value::Null),
                ("preparation_history_event_id", prepared["id"].clone()),
                ("history_event_id", events.last().unwrap()["id"].clone()),
                ("history_refresh_page_token", json!(step)),
            ] {
                reply[field] = value;
            }
            // An activity takes a while to stop. An outage falls into that time.
            if delivering && case == "/slow-stop" && number <= 9 {
                if number == 5 {
                    return Some(("503 Service Unavailable", String::new()));
                }
                reply["delivered"] = json!(false);
                reply["reason"] = json!("cancellation_scope_activity_stop_not_acknowledged");
                reply.as_object_mut().unwrap().remove("history_event_id");
            }
            return ok(reply);
        }
        Some("/heartbeat") => {
            let sent: Value = serde_json::from_str(body).unwrap();
            return ok(
                json!({"task_id": "late", "workflow_task_attempt": 3, "renewed": true,
                "lease_owner": sent["lease_owner"], "reason": null, "task_status": "leased",
                "run_status": "running", "lease_expires_at": "2099-01-01T00:00:00.000000Z"}),
            );
        }
        Some("/history") => {
            let events = after(case, body.contains("deliver"));
            return ok(json!({"task_id": "late", "workflow_task_attempt": 3,
                "history_events": events, "next_history_page_token": null}));
        }
        Some("/complete" | "/fail") => {
            return ok(json!({"outcome": "completed", "recorded": true}))
        }
        _ => {}
    }
    task_containment::faulty_then_next(path, body, 0).or_else(|| {
        ok(json!({"worker_id": "late", "outcome": "deregistered",
            "recovered_workflow_task_count": 0}))
    })
}

/// Cleans up in the cancelled scope for half of the time that is left.
async fn late_scope(ctx: WorkflowContext, input: Value) -> Result<Value> {
    let scope = ctx.open_cancellation_scope(false).await?;
    let inner = match input[0].as_str() {
        Some("nested") => Some(scope.context().open_cancellation_scope(false).await?),
        _ => None,
    };
    let scoped = inner.as_ref().unwrap_or(&scope).context();
    let work = ctx.start(scoped.sleep(Duration::from_secs(86_400)));
    scope.cancel(Some("not needed"))?;
    let Err(Error::CancellationScopeRequested(cancelled)) = work.await else {
        panic!("the scope is cancelled");
    };
    let left = cancelled.context.root_context().remaining()?;
    let _shield = scoped.cancellation_shield()?;
    scoped
        .sleep(Duration::from_secs((left.as_secs() / 2).max(1)))
        .await?;
    ctx.activity("release", json!([])).await?;
    Ok(json!([
        left.as_secs(),
        cancelled.context.deadline().to_string()
    ]))
}

fn started(case: &str) -> (MockWorkerServer, Worker) {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(server),
        ..MockWorkerBehavior::default()
    });
    let client = Client::new(format!("{}{case}", server.base_url())).unwrap();
    let mut worker = Worker::new(client, "queue")
        .worker_id("late")
        .poll_timeout(Duration::from_millis(10));
    worker.register_workflow("late-scope", late_scope);
    (server, worker)
}

/// The timer that the cleanup starts, in seconds.
async fn cleanup_timer(case: &str, requests: [usize; 2]) -> u64 {
    let (server, worker) = started(case);
    worker.poll_workflow_once().await.unwrap();
    for (step, count) in ["prepare", "deliver"].into_iter().zip(requests) {
        let sent = server.request_bodies(&format!("{case}{TASK}/cancellation-scopes/{step}"));
        assert_eq!(sent.len(), count, "{case} {step}");
        for body in sent {
            assert_eq!(body["accepts_cleanup_ends_at"], true, "{case} {step}");
        }
    }
    let completions = server.request_bodies(&format!("{case}{TASK}/complete"));
    let commands = completions[0]["commands"].as_array().unwrap();
    assert_eq!(commands.len(), 1, "{case}");
    assert_eq!(commands[0]["type"], "start_timer", "{case}");
    commands[0]["delay_seconds"].as_u64().unwrap()
}

#[tokio::test]
async fn a_run_that_stood_still_goes_on() {
    assert_eq!(cleanup_timer("/before-prepare", [1, 1]).await, 15);
    // No time is left, so the workflow waits for its shortest time.
    assert_eq!(cleanup_timer("/before-deliver", [1, 1]).await, 1);
}

#[tokio::test]
async fn the_cleanup_time_comes_from_the_delivery() {
    assert_eq!(cleanup_timer("/new-run", [1, 1]).await, 15);
    let far = cleanup_timer("/without-field", [1, 1]).await;
    assert_eq!(far, (YEAR.as_secs() - 1) / 2);
}

/// The Server asks to wait for longer than the 5 seconds of one request.
#[tokio::test]
async fn the_worker_waits_until_the_activities_of_the_scope_have_stopped() {
    let started = Instant::now();
    assert_eq!(cleanup_timer("/slow-stop", [1, 10]).await, 15);
    assert!(started.elapsed() > Duration::from_secs(5));
}

#[tokio::test]
async fn a_refusal_says_that_the_cleanup_time_is_over() {
    let (server, worker) = started("/refused");
    let failed = async {
        while server.request_count("/refused/api/worker/workflow-tasks/late/fail") == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), worker.run_until(failed))
        .await
        .expect("the worker reports the refusal")
        .unwrap();
    let reports = server.request_bodies("/refused/api/worker/workflow-tasks/late/fail");
    let message = reports[0]["failure"]["message"].as_str().unwrap();
    assert!(
        message.contains("The cleanup time of the cancelled scope is over"),
        "{message}"
    );
}

/// Two runs of SDK 6.17.0 that had no outage, and the same ones with a far date
/// and the end of the cleanup time in their delivery.
#[test]
fn a_replay_finds_the_timer_that_used_the_remaining_time() {
    let worker = started("/replay").1;
    let run = |events: Vec<Value>| {
        let start = &events[0]["payload"];
        let task = json!({"task_id": "late", "workflow_type": "late-scope", "payload_codec": "avro",
            "workflow_id": start["workflow_instance_id"], "run_id": start["workflow_run_id"],
            "lease_owner": "late", "workflow_task_attempt": 1,
            "arguments": start["command"]["payload"], "history_events": events});
        let task = serde_json::from_value(task).unwrap();
        worker
            .execute_workflow_task_decision(task)
            .unwrap()
            .commands
    };
    for name in ["completed", "completed_nested"] {
        let without_end = recorded(name);
        let mut with_end = with_far_date(without_end.clone());
        let delivery = position(&with_end, "CancellationScopeDelivered");
        with_end[delivery]["payload"]["cleanup_ends_at"] = at(&without_end, OLD_DATE);
        let results = [without_end, with_end].map(|events| {
            let commands = run(events);
            assert_eq!(commands.len(), 1, "{name}");
            assert_eq!(commands[0]["type"], "complete_workflow", "{name}");
            decode_wire_value(&commands[0]["result"], DEFAULT_CODEC).unwrap()
        });
        assert_eq!(results[0], results[1], "{name}");
        assert_eq!(results[0][0], 29, "{name}");
    }
}
