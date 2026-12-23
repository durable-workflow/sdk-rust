# Test workflows

## Without a Server

```rust
use durable_workflow::{json, testing::WorkflowEnvironment};
# async fn test() -> durable_workflow::Result<()> {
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

Workflow code runs with the same engine as on a worker. Timers and the delays between
retries take no time. Signals, child workflows, `select`, sessions, continue-as-new and
cancellation need a Server; they return
[`Error::Testing`](crate::Error::Testing) here.

A test stops after 10,000 steps. Change that with
[`max_steps`](crate::testing::WorkflowEnvironment::max_steps). Steps in `ctx.parallel` run one
after the other here, so a test doesn't show which one is faster.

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
