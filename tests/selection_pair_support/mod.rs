//! The selection pair workflows that `tests/selection_pairs_server.rs` runs
//! live and the replay corpus replays from their recorded histories. Native
//! 3.67.0 admits a timer racing a child, a group of children or a condition
//! wait (Server #1808, `server_capabilities.selection_member_pairs`). Rust
//! leaves the pair check to the Server, so these need no worker change.

#![allow(dead_code)]

use durable_workflow::{
    json, ChildWorkflowOptions, Client, ConditionWaitOptions, Error, ParallelOperation, Value,
    Worker,
};
use std::time::Duration;

pub const PAIR: &str = "tests.rust-selection-pair";
pub const CHILD: &str = "tests.rust-selection-pair-child";

/// Each pair the workflow selects over, by the name the test starts it with.
pub const PAIRS: [&str; 7] = [
    "child-beats-timer",
    "timer-beats-child",
    "group-beats-timer",
    "timer-beats-condition",
    "condition-beats-timer",
    "ordered-condition-beats-timer",
    "timer-beats-ordered-condition",
];

fn members(
    ctx: &durable_workflow::WorkflowContext,
    pair: &str,
    queue: &str,
) -> Result<Vec<(&'static str, ParallelOperation)>, Error> {
    let child = |seconds: u64| {
        ParallelOperation::child_workflow(
            CHILD,
            ChildWorkflowOptions::new(queue.to_owned()),
            json!([seconds]),
        )
    };
    let timer = |seconds: u64| ParallelOperation::timer(Duration::from_secs(seconds));
    // The condition waits for an `approve` signal. A timeout makes it
    // receipt-ordered on a Server that lets workers author ordered
    // conditions, so a timer that fires is only a candidate.
    let condition = |timeout: Option<u64>| {
        let mut options = ConditionWaitOptions::new("approval", "sha256:approve-received");
        if let Some(timeout) = timeout {
            options = options.timeout(Duration::from_secs(timeout));
        }
        let reads = ctx.clone();
        ParallelOperation::condition(options, move || Ok(!reads.signals("approve")?.is_empty()))
    };
    Ok(match pair {
        "child-beats-timer" => vec![("child", child(0)), ("timer", timer(60))],
        "timer-beats-child" => vec![("child", child(3)), ("timer", timer(1))],
        "group-beats-timer" => vec![
            (
                "children",
                ParallelOperation::group(vec![child(0), child(2)]),
            ),
            ("timer", timer(60)),
        ],
        "timer-beats-condition" => vec![("timer", timer(1)), ("approval", condition(None))],
        "condition-beats-timer" => vec![("timer", timer(60)), ("approval", condition(None))],
        // The test signals before the timer fires, then waits for the fire.
        "ordered-condition-beats-timer" => {
            vec![("timer", timer(4)), ("approval", condition(Some(240)))]
        }
        "timer-beats-ordered-condition" => {
            vec![("timer", timer(1)), ("approval", condition(Some(240)))]
        }
        other => return Err(Error::WorkerLoop(format!("unknown selection pair {other}"))),
    })
}

pub fn pair_worker(client: &Client, queue: &str) -> Worker {
    let mut worker = Worker::new(client.clone(), queue).poll_timeout(Duration::from_millis(200));
    let child_queue = queue.to_owned();
    worker.register_workflow(PAIR, move |ctx, input| {
        let queue = child_queue.clone();
        async move {
            let pair = input[0].as_str().unwrap_or_default().to_owned();
            let selected = ctx.select_keyed(members(&ctx, &pair, &queue)?).await?;
            // A losing timer keeps running until the workflow cancels it. A
            // losing child, group or condition can't be cancelled this way.
            let mut timer_losers = Vec::new();
            for loser in selected.remaining() {
                if loser.kind == "timer" {
                    loser.cancel().await?;
                    timer_losers.push(loser.kind.clone());
                }
            }
            if pair == "timer-beats-child" {
                // The losing child keeps running and completes meanwhile.
                ctx.sleep(Duration::from_secs(6)).await?;
            }
            Ok(json!({
                "pair": pair,
                "winner": format!("{:?}", selected.key),
                "kind": selected.kind,
                "timer_losers": timer_losers,
            }))
        }
    });
    worker
        .declare_workflow_signals(PAIR, &["approve"])
        .expect("declared signal");
    worker.register_workflow(CHILD, |ctx, input| async move {
        let seconds = input[0].as_u64().unwrap_or_default();
        if seconds > 0 {
            ctx.sleep(Duration::from_secs(seconds)).await?;
        }
        Ok(Value::from(seconds))
    });
    worker
}
