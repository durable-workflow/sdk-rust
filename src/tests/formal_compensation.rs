//! Holds [`Saga`] to the formal compensation model (durable-workflow/server#1840).
//!
//! The Lean model in the server's `formal/DurableWorkflow/Compensation` proves
//! the order a saga unwinds in: reverse registration order with none skipped,
//! a stop at the first failure, and the failure named by its registration
//! order. `fixtures/formal-compensation-v1.json` is the model's
//! `lake exe vectors compensation` output, copied from the server's
//! `formal/vectors`; copy it again when it changes.
//!
//! [`Saga::compensate`] consumes the saga, so a second compensation or a
//! registration after compensation cannot be written: the model's
//! compensate-once steps after the first compensation hold by construction.
//! There is no `ContinueOnError`, so that scenario is skipped.
use super::*;

#[derive(serde::Deserialize)]
struct Vectors {
    fixture_schema: String,
    scenarios: Vec<Scenario>,
}

#[derive(serde::Deserialize)]
struct Scenario {
    id: String,
    continue_on_error: bool,
    steps: Vec<Value>,
}

fn compensation_event(event_type: &str, sequence: u64, activity_type: &str) -> HistoryEvent {
    let mut payload = json!({
        "sequence": sequence,
        "activity_type": activity_type,
        "message": format!("{activity_type} failed"),
        "exception_type": "PlannedFailure",
        "non_retryable": true,
    });
    if event_type == "ActivityCompleted" {
        payload["result"] = fixture_envelope(Value::Null);
    }
    history_event(event_type, payload)
}

async fn compensate_all(ctx: WorkflowContext, names: Vec<String>) -> Result<Value> {
    let mut saga = ctx.saga();
    for name in names {
        saga.add_compensation(name, json!([]))?;
    }
    saga.finish(Err(Error::Codec("forward step failed".to_string())))
        .await
}

/// Replays the saga turn by turn: each compensation it schedules completes,
/// or fails when its registration order is listed. Returns the registration
/// orders that ran and the failure reported.
fn unwind(names: &[String], fails: &[usize]) -> (Vec<usize>, Vec<usize>) {
    let mut history = Vec::new();
    let mut ran = Vec::new();
    let mut task_context = TaskContext::from_waker(noop_waker_ref());
    loop {
        let ctx = workflow_context(history.clone());
        let mut future = Box::pin(compensate_all(ctx.clone(), names.to_vec()));
        match future.as_mut().poll(&mut task_context) {
            Poll::Ready(Err(Error::SagaCompensationFailed(failure))) => {
                assert!(matches!(*failure.initiating_failure, Error::Codec(_)));
                return (ran, vec![failure.compensation_registration_order]);
            }
            Poll::Ready(Err(Error::Codec(_))) => return (ran, Vec::new()),
            Poll::Ready(other) => panic!("the saga returned {other:?}"),
            Poll::Pending => {
                let commands = ctx.take_commands().expect("compensation command");
                assert_eq!(
                    commands.len(),
                    1,
                    "one compensation at a time: {commands:?}"
                );
                let activity_type = commands[0]["activity_type"].as_str().unwrap();
                let order = names.iter().position(|name| name == activity_type).unwrap() + 1;
                ran.push(order);
                let event = if fails.contains(&order) {
                    "ActivityFailed"
                } else {
                    "ActivityCompleted"
                };
                history.push(compensation_event(
                    event,
                    history.len() as u64 + 1,
                    activity_type,
                ));
            }
        }
    }
}

fn orders(value: &Value) -> Vec<usize> {
    value
        .as_array()
        .unwrap()
        .iter()
        .map(|order| order.as_u64().unwrap() as usize)
        .collect()
}

#[test]
fn saga_follows_the_formal_compensation_model() {
    let vectors: Vectors =
        serde_json::from_str(include_str!("fixtures/formal-compensation-v1.json")).unwrap();
    assert_eq!(
        vectors.fixture_schema,
        "durable-workflow.formal-compensation/v1"
    );
    let mut checked = 0;
    for scenario in vectors
        .scenarios
        .iter()
        .filter(|scenario| !scenario.continue_on_error)
    {
        let mut names = Vec::new();
        let mut compensated = false;
        for (index, step) in scenario.steps.iter().enumerate() {
            let at = format!("{} step {index}", scenario.id);
            if compensated {
                // Ownership already rules out what comes after: no later
                // registration and no second compensation can be written.
                continue;
            }
            match step["op"].as_str().unwrap() {
                "add" => {
                    assert_eq!(step["expect"], "registered", "{at}");
                    names.push(step["name"].as_str().unwrap().to_string());
                }
                "compensate" => {
                    let (ran, failed) = unwind(&names, &orders(&step["fails"]));
                    assert_eq!(ran, orders(&step["expect_ran"]), "{at}");
                    assert_eq!(failed, orders(&step["expect_failed"]), "{at}");
                    compensated = true;
                }
                other => panic!("{at}: unknown op {other}"),
            }
        }
        checked += 1;
    }
    assert!(checked > 0);
}
