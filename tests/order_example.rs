//! `examples/order.rs` is the workflow on the start page of the Rust portal.
use durable_workflow::{json, testing::WorkflowEnvironment, Result};

#[allow(dead_code)]
#[path = "../examples/order.rs"]
mod example;

#[tokio::test]
async fn an_order_is_charged_and_shipped_after_the_wait() -> Result<()> {
    let mut env = WorkflowEnvironment::new()?;
    example::register(env.worker_mut());
    assert_eq!(
        env.run_workflow("order", "1001").await?,
        json!("TRACK-1001")
    );

    let history = env.last_history().expect("a history").export();
    let steps: Vec<_> = history["history_events"]
        .as_array()
        .expect("events")
        .iter()
        .filter_map(|event| {
            let kind = event["event_type"].as_str().or(event["type"].as_str())?;
            match kind {
                "ActivityScheduled" | "ActivityCompleted" => {
                    Some(event["payload"]["activity_type"].as_str()?.to_string())
                }
                "TimerScheduled" | "TimerFired" => Some("wait".to_string()),
                _ => None,
            }
        })
        .collect();
    let mut order = steps.clone();
    order.dedup();
    assert_eq!(order, ["charge", "wait", "ship"], "{steps:?}");
    Ok(())
}
