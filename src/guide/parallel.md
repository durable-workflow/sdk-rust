# Parallel work

[`ctx.parallel`](crate::WorkflowContext::parallel) waits for several steps and returns
their results in the order in which you wrote them. If one fails, it returns
[`Error::ParallelFailed`](crate::Error::ParallelFailed), and the others keep running.

## When one of them fails

Choose another behavior by name, and allow it on the worker:

```rust,no_run
use durable_workflow::{Client, ParallelFailurePolicy, Worker};
# fn configure(client: Client) {

let worker = Worker::new(client, "payments").parallel_group_policies([
    ParallelFailurePolicy::CancelRemaining,
    ParallelFailurePolicy::Settle,
]);
# }
```

| Method | What it does |
| --- | --- |
| `parallel_cancel_remaining` | Cancels the others and returns the first failure |
| `parallel_settled` | Waits for all of them and returns each result or failure |
| `parallel_propagate` | Returns the failure that happened first. The others keep running |

Use one policy for a whole group, and don't change it for runs that already started.

## The first of two

[`ctx.select`](crate::WorkflowContext::select) and
[`ctx.select_keyed`](crate::WorkflowContext::select_keyed) wait for the first of two
steps, for example an activity and a timer. The other one keeps running. `cancel()` on its
handle stops it. The Server lists the
[pairs that it supports](https://durable-workflow.com/docs/features/concurrency#selection-pairs).
