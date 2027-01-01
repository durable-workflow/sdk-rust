# Workers

## How many tasks run at once

A worker runs up to 10 workflow tasks and 10 activities at the same time:

```rust,no_run
use durable_workflow::{Client, Worker};
# fn configure(client: Client) {

let worker = Worker::new(client, "payments")
    .max_concurrent_workflow_tasks(4)
    .max_concurrent_activity_tasks(20);
# let _ = worker;
# }
```

Queries don't count. A local activity runs inside its workflow task, so the limit for activities
doesn't apply to it. Clones of a worker share its limits.

## The Server is away

A worker keeps running while the Server restarts or the network fails. It tries again
with a growing delay of up to 4 seconds, or as long as the Server's `Retry-After` says.
After 60 seconds it logs an error, and then every 5 minutes.

It keeps the result of a finished activity and sends it again until the activity's lease
ends. If only the Server's answer was lost, the result is still recorded once. A worker
that is stopping sends the result until its shutdown time ends, and for at least 5
seconds. If the Server never takes it, `run_until` returns an error that names the
activity.

[`Worker::recover_transient_outages(false)`](crate::Worker::recover_transient_outages)
makes a worker give up after the retries of its
[`WorkerRetryPolicy`](crate::WorkerRetryPolicy).

## The Server refuses the token

At startup, the worker stops at once. A running worker logs an error and tries again,
because a proxy can fail for a moment or somebody may be changing the token. When one
kind of request has been refused for 5 minutes, `run` returns
[`Error::WorkerTokenRefused`](crate::Error::WorkerTokenRefused). Change that time with
[`Worker::refused_token_timeout`](crate::Worker::refused_token_timeout).

Each kind of request counts by itself: a worker whose heartbeats are refused stops, even
if it still gets tasks.

## One task fails

The worker logs the error and goes on with its other tasks:

| What goes wrong | What happens next |
| --- | --- |
| An activity returns an error or panics | The activity's retry policy decides |
| Workflow code panics | The Server tries again with a growing delay. Deploy fixed code, and the run goes on |
| A call in workflow code is wrong, such as an activity with an empty task queue. Handling its error changes nothing | The same |
| The Server refuses what a workflow asks for, such as a queue name that is too long | The same |
| The workflow's code no longer matches its history | The run waits. Deploy matching code, then [repair](crate::guide::operations) the run |
| A query panics | The caller gets the panic's message |
| The Server refuses the report about a task | The Server hands the task out again |

Watch your logs for `the worker keeps running`. A run that keeps failing doesn't stop the
worker, so you wouldn't notice it otherwise.
