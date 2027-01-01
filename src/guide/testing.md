# Test workflows

## Without a Server

```rust
use durable_workflow::{json, testing::WorkflowEnvironment};
# #[tokio::main]
# async fn main() -> durable_workflow::Result<()> {
let mut env = WorkflowEnvironment::new()?;
env.register_activity("greet", |_, args| async move {
    Ok(json!(format!("Hello, {}!", args[0].as_str().unwrap())))
});
env.register_workflow("hello", |ctx, args| async move {
    ctx.activity("greet", args).await
});
assert_eq!(env.run_activity("greet", "Ada").await?, json!("Hello, Ada!"));
env.mock_activity("greet", |_, _| async { Ok(json!("mock greeting")) });
assert_eq!(env.run_workflow("hello", "Ada").await?, json!("mock greeting"));
# Ok(())
# }
```

Workflow code runs with the same engine as on a worker, so a call that this crate
documents behaves here as it does there. A test runs in memory, with its own clock: timers
and the delays between retries take no time, and
[`ctx.replay_now()`](crate::WorkflowContext::replay_now) moves on with the timers. An activity
finishes at once, unless you say that it
[never finishes](crate::testing::WorkflowEnvironment::activity_never_finishes).

A failed activity is tried again as on a Server: as its policy says, or without a limit. If an
activity without a limit fails 100 times in a row and nothing else can end the wait, the test
fails and names the error.

### Signals and cancellation

Say before the run what arrives, and when:

```rust
use durable_workflow::{
    json, testing::WorkflowEnvironment, Client, ConditionWaitOptions, ParallelOperation, Worker,
};
use std::time::Duration;
# #[tokio::main]
# async fn main() -> durable_workflow::Result<()> {

let worker = Worker::new(Client::new("http://localhost:8080")?, "orders");
let mut env = WorkflowEnvironment::from_worker(worker);
env.register_workflow("approval", |ctx, _| async move {
    let signals = ctx.clone();
    let approved = move || Ok(!signals.signals("approve")?.is_empty());
    let race = ctx
        .select_keyed(vec![
            ("approved", ParallelOperation::condition(
                ConditionWaitOptions::new("approved", "v1"), approved)),
            ("expired", ParallelOperation::timer(Duration::from_secs(3600))),
        ])
        .await?;
    Ok(json!(race.key))
});

// The signal comes after a minute of the workflow's time.
env.signal_after(Duration::from_secs(60), "approve", json!([true]))?;
assert_eq!(env.run_workflow("approval", ()).await?, json!("approved"));

// Nobody approves.
assert_eq!(env.run_workflow("approval", ()).await?, json!("expired"));

// Someone cancels the run after a minute.
env.cancel_after(Duration::from_secs(60), "withdrawn");
assert!(env.run_workflow("approval", ()).await.unwrap_err().is_cancellation());
# Ok(())
# }
```

A race of two steps that the Server doesn't support, such as a signal and a timer, fails the
test and names the two. Signals and cancellations are for the next run only. If nothing ends a wait, the test fails
and says what the workflow waits for.

### Child workflows

A child workflow doesn't run in its parent's test. Say what it returns with
[`mock_child_workflow`](crate::testing::WorkflowEnvironment::mock_child_workflow), and test
it on its own.
[`sent_signals`](crate::testing::WorkflowEnvironment::sent_signals) has the signals that the
workflow sent to others. After `continue_as_new` the next run follows in the same test.

### What needs a Server

Cancelling a [scope](crate::guide::cancellation), queries and updates, Nexus calls and worker
sessions return [`Error::Testing`](crate::Error::Testing) or aren't available here. Test them
against a Server.

Steps in `ctx.parallel` run one after the other, so a test doesn't show which one is faster.
A test stops after 10,000 steps. Change that with
[`max_steps`](crate::testing::WorkflowEnvironment::max_steps).

## Replay histories before you deploy

Changed workflow code must still fit the runs that are open. Export a history with
`dw workflow:history-export` or
[`Client::export_workflow_history`](crate::Client::export_workflow_history), and replay it with the new code:

```rust,no_run
use durable_workflow::testing::{WorkflowEnvironment, WorkflowHistory};
# fn replay(env: WorkflowEnvironment) -> std::result::Result<(), Box<dyn std::error::Error>> {
let export = serde_json::from_slice(&std::fs::read("workflow-history.json")?)?;
let history = WorkflowHistory::from_export(export)?;
let report = env.replay(&history)?;
assert!(report.completed); // A running snapshot can remain durably pending.
# Ok(())
# }
```

No activity runs. If a step changed, you get
[`Error::NonDeterministicReplay`](crate::Error::NonDeterministicReplay) with the step, what
was expected and, for a plain call, the line in your code. A step beyond the end of the
history also fails. To accept your own change, use a [patch](crate::guide::versioning).

The arguments of activities and signals are compared as well:

```text
The arguments of activity "charge" (step 1) differ from the recorded ones (recorded -> now):
  [0].amount: 4200 -> 0
```

This finds, for example, a renamed input field, which an open run reads as empty. If you
changed the arguments on purpose, name the activity:
`env.accept_changed_arguments(["charge"])`.

A running worker can compare them too. `worker.changed_arguments(ChangedArguments::Warn)`
logs a difference and goes on. `ChangedArguments::Block` holds the run until you deploy code
that fits and [repair](crate::guide::operations) it. The default is `Off`.

## Code that replays

| Instead of | Use |
| --- | --- |
| Iterating over a `HashMap` to start steps | A `BTreeMap`, or sorted keys |
| The system clock | `ctx.replay_now()?` |
| Random numbers, UUIDs | `ctx.side_effect(...)` |
| `tokio::time::sleep` | `ctx.sleep(...)` |
| `tokio::select!` | `ctx.select(...)` |
| `join!` with steps | `ctx.parallel(...)` |
| Network and files | An activity |

At every wait, the worker drops the values of your workflow, and runs the code again from the start
once the step has ended. So a `Drop` in a workflow runs at every wait, and it must not panic.
