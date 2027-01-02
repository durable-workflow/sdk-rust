# Changelog

## [Unreleased]

### Fixed

- **A worker stops without an error after a cancelled activity.** If the Server had cancelled an activity, and the worker
  learned of that while it reported the activity's outcome, a stop in that moment ended with an error. It also said that the
  activity might run again, which wasn't true. Nothing was lost by it.

## [6.28.0] - 2027-01-02

### Changed

- **A step that is still open when its scope is cancelled now always gives the scope's cancellation.** This is about steps
  that the workflow started with `start()` and awaits later. Before, the same await could give the cancellation at first, and
  in a later workflow task the step's own failure or result, for example `ActivityFailed` with the kind `Cancelled`. The run
  then stood still. Now, when the cancellation of a scope is delivered:
  - A step that is still open gives the workflow that cancellation, at each await, then and later. A started group or race
    does so as a whole.
  - The step at which the workflow gets the cancellation counts as open, even if it had just ended.
  - Any other step that ended by itself before the delivery keeps its result or its failure.
  - A step with the policy `Abandon` runs to its end, but the workflow never gets its result.
    Before, it got the result of an activity that had ended just before the cancellation was delivered at it.
- **A workflow can no longer go on with the error that its code doesn't fit the history.** Calls such as `activity()` returned
  `Error::NonDeterministicReplay` to the workflow's code. A workflow that handled every error, for example with a fallback,
  went on from there and recorded steps that never should have happened. Now the task fails with the error's reason, and the
  call never returns. Calls that don't wait, such as `side_effect()`, still return the error, but nothing that the workflow
  does then is recorded. The run stays open until a worker with fitting code takes over.

### Fixed

- **A call in a cancelled scope no longer takes the step of a later one.** In a scope whose cancellation has arrived, a call
  without a shield returns the cancellation and leaves nothing in history. When the run was replayed, such a call could take
  the next recorded step as its own, as in 6.27.0. Now the worker decides it from the cancellation alone:
  - A group in the cancelled scope, and then one with another failure policy outside it: the run stood still
    (`parallel_group_policy_changed`).
  - A race with a condition, and then one with the same condition outside it: the first race won instead of giving the
    cancellation, and the run stood still.
  - A scope without a shield in the cancelled one, and then the shielded scope of the cleanup: **the first scope's
    activities ran**, although it was cancelled.
- **A run no longer stands still if its workflow opens a scope inside one whose cancellation is under way.** The Server
  delivers a scope's cancellation at one step. If that step has the policy `WaitCancellationCompleted`, the delivery waits
  until it has stopped. Meanwhile the workflow could go on outside the scope, for example after a timer, and open another
  scope in it through a context that it had kept. The Server refuses that until the delivery, and the run stood still for
  good, also if the new scope was shielded. Now the new scope waits for the delivery. Then it gives the cancellation, or
  runs if it's shielded.
- **A race's member that never started gives its scope's cancellation at every await.** If a race is decided when it begins,
  for example by a condition that is already true, its other members don't start until the workflow awaits them. In a
  cancelled scope, only the first such await gave the cancellation, the next one `DurableOperationCancelled`, and in a
  shield the member even started. Now each of them gives the cancellation, and the member never starts.
- **A worker can use a session ID again after its session has ended.** From Server 3.86.0 on, such an ID gets a new session.
  But the worker refused the new session's activities if it still knew the old one. The run then stood still if it went on
  for longer than its session's TTL, which is 30 minutes by default. And when ten workflows had each used a session of their
  own, the next one waited until the lease of one of them was over, two minutes by default, although the Server had already
  freed a slot. Now the worker takes each session that the Server gives it.
- **A worker stops without an error when a session is no longer its own.** When a worker stops, it closes its sessions. If
  another worker had one of them by then, or if it didn't exist any more, the Server refused that, and the worker ended with
  the refusal as its error. Nothing was lost by it. A `close()` in your own code still returns this error.
- **A session ID can be used again with other options,** for example with another lease. The Server gave the activity to the
  worker, which refused it because it still knew the session with the earlier options. The run stood still, with Server
  3.85.0 too.
- **A started condition ends when the workflow makes it true.** A workflow started a wait for a condition with `start()`, made
  the condition true in its own code, for example after an activity, and then awaited it. The run stood still, or the
  condition's limit passed although it was true. That also happened in a started group or race. Now the worker checks every
  open condition again each time the workflow can't go on by itself, and before each local activity.
- **The cleanup of a cancelled run outlasts an outage, whatever the worker's clock says.** The worker sends the result of a
  cleanup again until the cleanup time is over. But it read that end from its own clock. If that was ahead of the Server's by
  more than what was left, and the Server was away just then, the worker gave up after the first try. The cleanup's local
  activities then ran again, or the run ended with `cleanup_timed_out` and without their results. Now the worker uses only
  the Server's times for that.
  - The confirmation that a cancelled activity has stopped wasn't repeated either with such a clock. The run then waited
    longer before it cleaned up.
  - Trace data of a task also got lost.
- **A heartbeat that gets no answer is repeated.** If the Server was away for a few seconds, the activity went on, but that
  heartbeat was lost. If the next one came after the `heartbeat_timeout`, the Server ended the attempt, and with one attempt
  the activity failed for good. Now the worker repeats the newest heartbeat with its details until the Server answers.
  - `ActivityContext::heartbeat` waits for the answer for 1 second at most. Before, it was 5, for each heartbeat. Until the
    Server answers, the next heartbeats replace the waiting one and return at once.
  - It answers with `heartbeat_recorded: false` then, as before. If the attempt is over or cancelled, it's an error.
  - Every 5xx and a 429 count as no answer. Some of them were an error for the activity.
- **A worker that is stopping keeps the tasks that it still runs.** Once it was asked to stop, it sent no heartbeats any
  more, although it still finished its tasks for up to 25 seconds. After 30 seconds without one
  (`DW_WORKER_STALE_AFTER_SECONDS`), the Server took the worker for lost and gave its workflow task to another one. **A local
  activity that was running or waiting for its next attempt could then run on both workers, with the default settings too:**
  the last heartbeat can already be 10 seconds old when the worker is asked to stop. An activity in a worker session could
  fail. Now the heartbeats go on until the last task has ended, and report no free slots.
- **A local activity is reported as soon as it has ended.** When its function had returned, the worker first asked the Server
  whether it still had the workflow task. If the worker died while a slow Server answered, the function ran again. Now the
  outcome goes out at once, and the Server decides whether it still counts. Before each attempt, the worker asks as before.
- **A report no longer waits until the worker has read the Server's limits.** The first report of a worker, and then one each
  minute, waited for an answer from `GET /api/cluster/info`. Now the worker knows the limits and the payload storage from its
  start, and reads them again beside its other requests. Only a value that is too large for the known limits still waits.
  - **A local activity that blocks its thread can no longer exceed its time limit.** With `std::thread::sleep`, for example,
    its late result still counted. Now it's a timeout, but the worker can't stop such code before it returns.
- **An activity is no longer given up when another Server renews its lease.** With several Servers behind one address, the
  worker could renew an activity at a Server whose clock is a little behind the one that had given it out. It took that
  answer for an old one and dropped the running function. When the lease ran out, usually five minutes later, the Server
  started the next attempt, or the activity failed if it had only one. Heartbeats, worker sessions and the start of an
  activity with a heartbeat timeout had the same fault. Now the worker measures each answer by that answer's own time, and
  its own clock says which answer is newer. A lease that the Server shortens counts, too.
- **A worker session no longer ends while its workflow waits between two activities.** The worker renewed the session's lease
  only while an activity ran in it. After a pause longer than the lease, two minutes by default, the session was gone: the
  next activity went to another worker, without the files of the first, or never started if the session must not be taken
  over, and the run failed. Now a running worker renews its sessions until every workflow that used them has ended. Close a
  session in its last activity to free its slot at once; otherwise it's taken until its lease has run out. If your code
  created the session itself and no workflow used it, the worker keeps it until you close it or its TTL is over.
- **A worker whose clock is ahead of the Server's no longer takes its session for expired.** It compared the Server's times
  with its own clock. With a difference of more than the lease, it gave up each activity of the session.
- **A scope's cancellation is no longer lost at a started step that ends first.** If the workflow cancelled a scope and then
  awaited a step that it had started there, and the step ended before the cancellation was delivered, the workflow left the
  scope with the step's result. Its cleanup never ran. Now it gets the cancellation at that step.
- **The cancellation of an inner scope is no longer lost if the scope around it is cancelled later.** A workflow cancelled a
  scope and awaited a step in it. Then the worker was lost, the step ended, and after that the scope around it was cancelled,
  too, for example together with the run. The next worker delivered only the outer cancellation: the workflow got the step's
  result, and the inner scope's cleanup never ran. Now, of the requests that reach the step in time, the outermost one is
  delivered at it, and the others follow at the next step. In time means: requested before the step's end. A run that has
  gone on with the step's result already keeps it.
- **More runs with cancelled scopes, started steps and groups no longer stand still.** Each of these stopped the run in a later
  workflow task:
  - **An update that arrived just before a scope's cancellation was delivered.** The worker took it for a step, and left out
    what the workflow had decided in that task.
  - **Two races in a cancelled scope** of which the first got its winner after the second.
  - **The loser of a race in a cancelled scope, awaited** before the next step got the cancellation. The worker panicked.
  - **A scope opened right after `start()`** in a cancelled scope, in the same task.
  - **A delivery that began at a step which the workflow had only started so far,** for example at the first of two children.
  - **A delivery that began at a member that its failed group had left behind,** or that named a condition which the group had
    already cancelled.
  - **The losing timer of a race in the cleanup, awaited after the scope.** The workflow got the cancellation while the timer
    was open, and its own end in a later workflow task. Now it always waits for the timer's own end: the timer began after
    the cancellation was delivered.
  - **The run or an outer scope was cancelled while the steps of a cancelled inner scope were still stopping.** The worker
    delivered the cancellation at such a step again, and the Server or the next workflow task refused that.
  - **The loser of a race, awaited in the cleanup's shield** after the scope was cancelled. A losing timer never returned, and a
    losing child could return its own failure. Now the cleanup gets the scope's cancellation there, as at every other step that
    was open.
- **A scope that is shielded from its parent holds a cancellation from outside back at every step.** In such a scope, the workflow
  awaited a step that it had started before the scope. A cancellation of the run or of a scope around it arrived there, and a
  cleanup that passed the error on with `?` lost its remaining steps. Now the await gives the step's own result, also for the
  loser of a race, and the cancellation arrives after the shielded scope.
- **The run's cancellation is no longer lost at a started step that stops.** The workflow awaited a child workflow from `start()`
  after the run had been cancelled. The child stopped because of that, and the await returned the child's own failure, so the
  cancelled run could end as failed. Now the await returns the cancellation, also if an activity or a timer ended by itself
  after the request.
- **A replay no longer knows a cancellation before the workflow got it.** If the cancellation of the run or of a scope arrived at a
  step from `start()`, `is_cancellation_requested()`, `throw_if_cancellation_requested()` and `cancellation_context()` said so
  from `start()` on in the next replay, and not from the await on. Code that asked in between took another way than before, and
  could skip its cleanup.
- **A side effect no longer runs several times around a cancellation.** After `start()` in a cancelled scope, or before the await
  of a step that takes the cancellation, the worker ran the workflow's code again, and with it the function of each
  `side_effect()` and `uuid_v4()` there. Now the function waits until the cancellation is delivered, and then runs for the first
  time. Until then, the call returns `Error::ObservationFrontier`, and the worker drops what the code does with it. And if only
  the await takes the cancellation, the results before it are recorded first. Code that goes on beside a step that takes a
  cancellation, for example in a `join!`, can call `side_effect()` now. Before, the workflow task failed.
- **The run's cancellation is no longer lost at the loser of a race.** The run was cancelled during a shielded scope, and after
  it the workflow awaited the loser. It didn't get the cancellation there, but waited for the loser's own end, and the run could
  end as completed. Now the await returns the cancellation, and the loser stops. A later await of the same loser returns it again.
- **A NUL character in the reason of a scope's cancellation no longer stops the run.** The Server refuses such a reason, and
  with it the whole workflow task, each time. An update handler that passes on its caller's reason could stop a run like
  this. Now `cancel` and `request_scope_cancellation` return an error, so only that update fails.

## [6.27.0] - 2027-01-01

### Fixed

- **Awaiting the condition that won a race no longer stops the run.** If a signal or an update had made the condition true and
  the workflow called `await_result()` on its handle before its next step, the run stood still. The winner's handle now has
  the result at once.
- **Waiting again for a condition that lost its race no longer stops the run.** If its first limit passed while the workflow
  waited again, no workflow task succeeded any more. Now `await_result()` on such a condition is always a new wait, and its
  limit starts anew. If the first limit had passed before, the wait used to end at once. A condition that is true by now still
  returns at once.
- **The cleanup of a cancelled scope no longer waits again for a condition that lost its race.** `await_result()` now returns
  the scope's cancellation at once, also in a shield. It used to open a new wait, and the run could stand still. To wait in
  the cleanup, call `wait_condition()`. After the run's cancellation, a condition outside every scope still waits anew.
- **A scope's cancellation reaches the open members of a group that was started with `start()`.** If a member had failed and
  the workflow had gone on, cancelling the scope left the other members running: a child workflow or an activity went on to its
  end.
- **A group with a failure policy takes a child workflow beside other steps,** and in a nested group, as `parallel()` does.
  `parallel_settled()`, `parallel_cancel_remaining()` and `parallel_propagate()` refused it, although the Server allows it.
- **A cancellation no longer stops the run while a scope inside waits for its child.** A cancelled scope can wait for a child
  workflow with `CancellationPolicy::WaitCancellationCompleted`. If the scope around it or the run was cancelled meanwhile,
  the worker prepared that delivery first, the Server refused it, and the run stood still. Now the inner scope goes first.
- **A group returns the failure that came first.** If two members of a `parallel()` group failed, later workflow tasks could
  name the other one, and `completed` could hold members that only completed afterwards. A workflow that used either could
  stand still. No cancellation was needed for that.
- **A cleanup in a cancelled scope no longer stops the run.**
  - The workflow can try another step in the cancelled scope and then begin its cleanup there with a timer. That timer was
    taken for the step.
  - If a scope and the one around it were both cancelled, a timer in the inner one's cleanup was refused by the Server. It now
    starts outside both.
- **A group that was left keeps its failure.** With `parallel_propagate()`, a member could still be open when the workflow
  cancelled the scope. Later workflow tasks then got the scope's cancellation from the group, and the run stood still.
- **The workflow's time is the same in every replay.** `replay_now()` could jump ahead after `start()`, to the end of a step
  that the workflow hadn't awaited yet, and after a scope was left whose child was still stopping. A decision by the time could
  then go another way.

## [6.26.0] - 2027-01-01

### Removed

- **The payload reference of a workflow stream's item:** `payload_reference` of `WorkflowStreamAppendItem` and
  `WorkflowStreamItem`, and `WorkflowStreamAppendItem::from_reference()`. Put a reference of your own into the item's
  payload. The Server always refused the field from a client, and from version 3.84.0 on it also refuses a workflow task
  with it.

### Changed

- **The message of a failed workflow task says more.** For a recorded value that the workflow can't read, it has the activity,
  the place in the history, the Rust type and the decoder's error. Every report now has a `reason`, also for a difference from
  history.
- **With payload protection, the text of an error stays in the worker**
  ([.github#1095](https://github.com/durable-workflow/.github/issues/1095)). It can quote a value that is otherwise encrypted.
  The Server gets the error's type and a fixed sentence, and no causes. If your workflow or client reads the message of a
  failed activity or workflow, for example of an `ActivityError`, let it go by the type instead. The worker logs the text.
- **A query decodes a signal's arguments when it reads them.** `QuerySignal::arguments` and `arguments_avro_value()` are now
  methods that return a `Result`: write `signal.arguments()?` instead of `signal.arguments`. A signal that no handler
  reads costs nothing, and one that the worker can't read fails only the queries that read it.

### Fixed

- **A panic in a `Drop` of a workflow no longer stops its run.** A workflow's values are dropped at every wait, and a panic there
  threw away what the workflow had just decided. The run stood still, and a local activity before the wait ran again at every
  try. Now the task goes through, and the worker logs the panic once per task with the run and the type. A query and the
  validator of an update are protected, too. Correct the `Drop` anyway: if two values panic while they are dropped together,
  Rust ends the process.
- **A `Drop` in a waiting workflow has no effect.** `side_effect()` and `uuid_v4()` return the new `Error::WorkflowNotRunning`
  there; before, the closure ran at every wait, and nothing recorded its result.
- **A step that a `Drop` starts no longer makes the worker refuse an update** whose validator reads the workflow's state.
- **The worker's log says what happens with a run whose history doesn't fit the code:** it goes on by itself once a worker
  with fitting code starts. The log asked for `dw workflow:repair`, which isn't needed.

## [6.25.0] - 2027-01-01

### Removed

`patched()` and `get_version()` do the same without an option: a run that reaches a change for the first time takes the
new code and records a marker, and a run that passed the place before keeps the old code. With staged patches these
public names go:

- `Worker::supported_patch_ids()`.
- `Error::UnsupportedStagedWorkflowPatch` and `Error::UnsupportedSdkBehaviorFlag`.
- The module `tracked_history` with `TrackedWorkflowTaskHistory`, `WorkflowTaskTurn`, `WorkflowTaskInput`,
  `StagedWorkflowPatchState` and `StagedPatchReadiness`, and `Client::tracked_workflow_task_history()`.
- `testing::WorkflowHistory::from_tracked_export()`. Use `from_export()`.
- `testing::HistoryExportRevision` and `Client::export_workflow_history_with_revision()`. Use
  `Client::export_workflow_history()`.
- The last argument of `testing::WorkflowHistory::from_portable_export()` and `from_portable_export_json()`.

Errors that nothing produces any more are gone: `Error::RunFromAnOlderRelease`, and of `SearchAttributeUpdateError` all
except `NonFiniteFloat` and `DeleteAtStart`.

The worker doesn't offer logical turns and SDK behavior flags to the Server any more. An export, a history or a task that
has them is refused with an error that says so.

- **If you used `Worker::supported_patch_ids()`,** let the open runs of that task queue finish before you update. If the
  Server has `DW_WORKFLOW_TURN_ENROLLMENT` on, it gives a run with turns only to workers that offer them, so with the new
  version it waits without a message.
- **If you never used it,** nothing changes for your runs.

### Fixed

- **A local activity no longer runs behind a step that the Server refuses**
  ([.github#1089](https://github.com/durable-workflow/.github/issues/1089)). If a workflow set, for example, a search
  attribute that is too long and then called a local activity, the activity ran again on every try. The worker now has the
  Server record such steps before it runs the activity. That is one more request, and none if there are only local
  activities, side effects and patches before it.
- **A change ID with a space at its beginning or end fails the workflow task in the worker.** Before, the Server refused it.
- **A new `patched` or `select_version` in the code of a run that failed no longer breaks its replay.** It takes the old
  code there, as in a completed run. Before, the replay test reported a step that history doesn't have.

### Changed

- **The SDK needs Server 3.84.0 or later** ([#793](https://github.com/durable-workflow/sdk-rust/issues/793)). What was only
  there for older Servers is gone.
- **Large arguments can be handed on.** The arguments of a child workflow, of the next run and of a signal to another
  workflow go to the namespace's external payload storage if they are too large for the request. Before, the workflow task
  failed at every try.
- **The Server alone checks search attributes.** The SDK sends keys and values as they are, also with the spaces around a
  text. If the Server refuses one, the run waits, names the attribute and the reason under `task_attention`, and goes on
  with corrected code. Some mistakes used to end the run with an error of the SDK, and others didn't.
- **A replay test also compares why a failed run failed.** If the workflow now fails with an error of another type,
  `WorkflowEnvironment::replay` reports it. The message may differ.

## [6.24.0] - 2026-12-31

### Fixed

- **Steps that are too much for one workflow task together no longer end the run**
  ([.github#1061](https://github.com/durable-workflow/.github/issues/1061)). If they have more than 32 MiB or write more
  than 5,000 history events, the task fails with the reason, the size and the limit. The run stays open and goes on with
  corrected code. A local activity that ran before them doesn't run again.

### Changed

- **Large structured values are written several times faster** ([#810](https://github.com/durable-workflow/sdk-rust/issues/810)).
  A list of 9,000 objects takes 16 ms instead of 122.
- **Comparing a step's arguments with the recorded ones needs little stack**, however deeply they are nested.

## [6.23.0] - 2026-12-31

### Fixed

- **A worker could run out of memory with many large results in one run**
  ([#810](https://github.com/durable-workflow/sdk-rust/issues/810)). It decoded every recorded result at the start of
  each workflow task and kept them all until its end. With results of 1.6 MB, fewer than 40 were enough to use up 2 GB.
  The worker now decodes a value when the workflow reads it. The same holds for the results of local activities, child
  workflows, side effects and service calls, for signals and updates, and for the members of a group that is still open.

### Changed

- **Large structured values are read several times faster** ([#810](https://github.com/durable-workflow/sdk-rust/issues/810)).
  A list of 9,000 objects takes 9 ms instead of 53. The worker reads each recorded result again in every workflow task,
  so a run with many large ones gains the most.

## [6.22.0] - 2026-12-31

### Changed

- **A query and an update validation read the run's history like a workflow task**
  ([server#2345](https://github.com/durable-workflow/server/issues/2345)): page by page, however large the history is.
  With `Worker::sticky_cache`, a worker that still has the run reads only the events after the ones that it has.
- **Many short local activities run faster.** The worker renews the workflow task's lease at most once a second between
  them. Before, it did so twice for each. A cancellation that arrives between two of them reaches the workflow within
  about a second.

### Removed

- `QueryTask::history_export`. The first page in `QueryTask::history_events` has the same events with their payloads.

### Fixed

- **A worker never runs a workflow, answers a query or approves an update from a part of the history.** It reports the
  failure, also if a workflow task's last page is missing.
- **A workflow task replays only the events that it was given.** If the run got a new event while the worker read the
  history's pages, the workflow saw that event too early.
- **A very deeply nested value no longer ends the worker process.** In debug builds, reading a value with close to 1,024
  levels overflowed the stack.
- **A run whose history has more than 128 pages goes on.** It stood still once the worker had to read a cancellation.

## [6.21.0] - 2026-12-31

**This release needs Durable Workflow Server 3.83.0 or later.** Stop the workers, update the Server, then start the
workers with this release. A worker doesn't start with an older Server and says which version it found:

```text
This SDK needs Durable Workflow Server 3.83.0 or later. The Server at http://localhost:8080 is 3.82.0.
```

### Changed

- **A workflow declares a signal with the types of its arguments** ([server#2331](https://github.com/durable-workflow/server/issues/2331)).
  `Worker::declare_workflow_signal` takes the same tuple that `wait_signal_as` reads, and replaces
  `Worker::declare_workflow_signals`, which took only names. The Server now refuses a signal of another type when it's sent, so
  the sender learns of it. A worker also checks an encrypted signal before the workflow goes on.

  ```rust
  worker.declare_workflow_signal::<(bool, String)>("orders", "approve")?;
  ```

  Declare one signal per call, and use `()` for a signal without arguments. `Vec<Value>` takes any arguments.

### Fixed

- **A run that waits for an activity to stop doesn't hold up other runs**
  ([.github#1056](https://github.com/durable-workflow/.github/issues/1056)). After a scope with a waiting activity was
  cancelled, the workflow task went on asking until the activity had stopped, and kept one of the worker's slots. Now it
  ends at once, and the Server wakes the run.
- **With external payload storage, `Client::append_workflow_stream` works for every item up to the limit.** It sent an item
  over the storage's threshold as a reference, and the Server refused it with `501 rust_capability_not_implemented`. Items
  stay inline now. An append can have as many bytes as one payload, 2 MB by default, and more is an error that names the
  limit.
- **Values that are too large no longer stop a run or end it**
  ([.github#1060](https://github.com/durable-workflow/.github/issues/1060)). The Server takes at most 2 MB for one encoded
  payload if it isn't configured otherwise, and one step above that used to run again and again, or the run failed.
  - The result of an activity fails it once with the type `ActivityResultTooLarge`, also for a local activity.
  - A value of the workflow's own code fails only the workflow task, with `payload_encode_failed` as the reason. A
    local activity with too large arguments never runs.
  - The answer to an update may have 262,144 bytes encoded. Above that, the update fails with `UpdateResultTooLarge`, and a
    query gets an error at once.
  - Details of a failure that are too large are left out, and the log says so.
  - Every message names the size and the limit.
- **A workflow task records what it did before it goes on or fails**
  ([.github#1052](https://github.com/durable-workflow/.github/issues/1052)). It uses a checkpoint in the same task.
  - When the task has done more than 2 MB that isn't recorded yet, or its steps make more than 1,000 events, the worker
    records it before the next local activity runs. Before, all results of one workflow task had to fit into 1 MiB. The
    Server writes at most 5,000 events at once by default.
  - When the task fails, or a large value can't be stored, the local activities that ran are recorded first. Before, each
    new try ran them again.
- **A local activity can send any number of heartbeats.** The Server takes 1,000 for all its attempts, and the 1,001st made
  it fail for good. Now the newest one then takes the place of the attempt's last one.
- **If the external payload storage can't be reached, everything that fits inline goes inline**, after one attempt of at
  most 5 seconds. Before, the run stood still, and local activities ran again until the storage was back. Storage that is
  set up while a worker runs is used without a restart.
- **A signal for the wait that lost a race no longer stops a run at the next race.** If the signal came before the task
  ended that opened a second race, and that race took it, every try failed with `selection_operation_identity_mismatch`.
  Now the run goes on.
- **A payload with too many values no longer stops a run for good**
  ([.github#1058](https://github.com/durable-workflow/.github/issues/1058)). A worker reads at most 1,048,576 values and
  map keys from one payload, but it wrote more, and then no worker could read the history. Now the encoder keeps the same
  limits, those of `set_avro_decode_limits` included. A value of the workflow's code fails the workflow task with
  `payload_encode_failed`, and the run goes on with corrected code. A client's call returns the error.
- **An activity whose result can't be encoded fails with `ActivityCodecError`.** The activity ran again and again before,
  because the worker sent no failure.
- **An activity whose heartbeat is above the Server's payload limit fails with `ActivityCodecError`**
  ([.github#1058](https://github.com/durable-workflow/.github/issues/1058)), if it doesn't handle the error. It ran again
  without end before. The heartbeats of a local activity hold at most 16 MiB of details in all; with more, the activity's
  failure might not fit into its report.
- **The details of a heartbeat nest at most 16 levels**, because the Server refuses requests with much deeper JSON. More are
  an `Error::Codec`.
- **In a worker session, a heartbeat that can't be sent no longer ends the session.** The activity gets the error, as
  outside of a session.
- **An activity's failure is reported without its details if they can't be encoded**, and the log says so. The activity ran
  again and again before, because the worker sent no failure.
- **A value that can't be encoded no longer ends a run, and no step runs twice because of it**
  ([.github#1058](https://github.com/durable-workflow/.github/issues/1058)). If the arguments of a step, a side effect's
  value or the workflow's own result couldn't be encoded, the run failed for good. A workflow that handled the error went
  on without the step, and the next activity could run again. That is a mistake in the code, so now the workflow task fails
  with the reason `payload_encode_failed`, whatever the workflow does with the error, and the run goes on with corrected
  code. A replay of the history returns the new `Error::UnencodableValue`.
  `WorkflowStreamAppendItem::new` keeps such an error in the new field `encode_error`, and the append fails with it.
- **A local activity doesn't run again when its workflow task fails**
  ([.github#1052](https://github.com/durable-workflow/.github/issues/1052)). After a panic, or a wait for a signal that the
  worker doesn't declare, each new try ran the local activities of that task again. Now the worker records them first, with
  everything before them, and the next try fails at the same place without running them.
- **`cancel` of a scope reaches every step that was started in it** ([#783](https://github.com/durable-workflow/sdk-rust/issues/783),
  [.github#1046](https://github.com/durable-workflow/.github/issues/1046)). A child workflow or activity that nobody awaited,
  that had lost a race, or whose group had failed ran on, even after the workflow had ended. Now it's cancelled when the
  workflow waits for its next step, or before the run ends. An awaited handle of such a step returns
  `Error::CancellationScopeRequested`.
- **A signal that the workflow can't read doesn't stop its run** ([server#2331](https://github.com/durable-workflow/server/issues/2331)).
  A signal with arguments of the wrong type, one that isn't encrypted although the worker requires it, or one that can't be
  decrypted made every workflow task fail until a worker with other code came. Now the Server withdraws it, the worker logs a
  warning with its name, its ID and the reason, and the run goes on as if it hadn't come. If a key or a stored
  payload is missing, the run waits, and only when it reads that signal.
- **History says whose request cancelled a scope** ([sdk-python#805](https://github.com/durable-workflow/sdk-python/issues/805)).
  The worker told an update handler's request from the workflow's own by its place in history, and that can be wrong. Now
  the request names its update. This needs Server 3.83.0.
- **An update that cancels a scope no longer makes tasks fail while the cancellation of another scope waits**
  ([server#2337](https://github.com/durable-workflow/server/pull/2337)) for a child or an activity to stop. The update is
  answered after that cancellation, and other updates at once. This needs Server 3.83.0.

## [6.20.0] - 2026-12-30

**This release needs Durable Workflow Server 3.82.0 or later.** Stop the workers, update the Server, then start the
workers with this release. A worker doesn't start with an older Server and says which version it found:

```text
This SDK needs Durable Workflow Server 3.82.0 or later. The Server at http://localhost:8080 is 3.81.0.
```

### Removed

- **`Worker::local_activities`, `Worker::worker_sessions` and `Worker::parallel_group_policies` are gone.** Every worker now
  runs local activities, activities in a worker session and all three failure policies of a parallel group. Delete the calls.
  `max_concurrent_worker_sessions` stays, and its default is 10. `Error::ParallelGroupPolicyUnavailable` is gone, too.

### Fixed

- **One run can no longer stop the worker.** If the Server refused a workflow task because of a worker session,
  `Worker::run` ended with an error, and so did every worker that took the task next. An activity whose input couldn't be
  loaded, or an answer that the worker couldn't read, had the same effect. Now only the task fails, and the run shows the
  reason. The worker ends only if the Server refuses its token, its registration, its polls, its protocol version or its SDK.
- **A run no longer stands still at `parallel_settled`, `parallel_cancel_remaining` or `parallel_propagate`** because its
  worker didn't name the policy. The worker kept such a task until its lease ended, again and again, and the run didn't show
  the reason.
- **A run no longer stands still after its workflow has awaited the losing signal of a race in a cancelled scope.** The
  handle answered at once with `DurableOperationCancelled`, and the workflow went on. The next task tried to deliver the
  scope's cancellation at that handle, and the Server refused it on every attempt. The handle's answer is now the same in
  every task.
- **Every step before a local activity or a cancellation scope is recorded first.** Before, the
  worker left out the cancellation of a scope or of a race's loser, a signal to another workflow and a child whose start
  is awaited. A local activity behind one of them could run twice. And Server 3.81.0 refused a service call right before a
  scope, so the run stood still.

## [6.19.0] - 2026-12-30

**This release belongs to Server 3.81.0. Update both together:** stop the workers, update the Server and start the new
workers. This version needs that Server to clean up after a cancellation scope.

### Changed

- **A cleanup around a cancellation scope runs when the whole run is cancelled, also without a shield**
  ([.github#904](https://github.com/durable-workflow/.github/issues/904)). The run's cancellation now arrives where the
  error of `cancellation_scope` leaves the outermost scope. Before, it interrupted the next step, so the first step of the
  cleanup never started. Code that catches the error and goes on isn't interrupted any more: check
  `ctx.is_cancellation_requested()` first. A run that was
  cancelled in a scope before the upgrade may fail its replay as non-deterministic.
- **`open_cancellation_scope` is marked as deprecated.** It works as before, but this scope has no end, so a cleanup after
  it needs a shield. Use `cancellation_scope`, and return the steps or the handle that later code needs from its closure.

### Fixed

- **A local activity no longer runs twice if its condition had already lost.** The workflow saw its condition come true in a
  race, a group or with a time limit, and ran the next local activity in the same task. If another member had ended first,
  or the time was over, the Server refused the task, and it ran again. Now the end of such a condition is recorded before
  the local activity runs.
- **A run no longer stands still after a worker died between recording a task's steps and opening the next cancellation
  scope.** If an update arrived meanwhile, the next worker recorded its answer under the same ID, and the Server refused
  that on every attempt.
- **A wait that an inner scope's cancellation has already ended no longer fails a workflow task.** The task ran again about a
  second later.
- **`cancel()` on a child workflow, a group or a signal of a `select()` returns an error.** Before, the Server refused the
  request, and the run stood still. The new `Error::SelectionMemberNotCancellable` comes also if the member has ended. Only
  activities and timers can be cancelled like this. To cancel child workflows, start the `select()` in a
  `cancellation_scope`, cancel the scope and await the member's handle.
- **A run no longer stands still if it's cancelled while a worker opens a cancellation scope.** The worker had taken the task
  before the cancellation, and learned of it only in the scope. It started the cleanup without the run's cancellation, and
  no later replay fitted the history.
- **A worker that stood still doesn't start a local activity after its lease.** If it was frozen right after it had renewed
  the lease, another worker may have had the task by then, and the activity ran twice. Now it looks at its clock and asks
  the Server again.
- **A cancellation during a local activity no longer loses its result beside an open group.** If the workflow had started
  a group of activities or children and not awaited it, the worker left the group and the result out when it ended the
  task, so history never said that the local activity had run. Now it records both.
- **A step that was started in a shield no longer blocks a cancelled run.** If the run was cancelled in the shield, and
  the workflow awaited the step after it, every replay failed, so the cleanup never ran. If a local activity ran between
  the two, its result was lost too.
- **`scope.cancel()` reaches the steps of a scope that the workflow has left, also if it awaits them in a shield.** Before,
  the shield held the cancellation back until the step ended by itself. If the run had been cancelled too, its cleanup
  time ran out meanwhile, and the cleanup never ran.
- **A run goes on if a scope's cancellation arrives at a step that was started in a shield.** Every replay failed, so the
  cleanup never ran.
- **A timer in a shield no longer blocks a run that's cancelled in an outer scope**, if the workflow then awaits a step of
  an inner scope. Every replay failed, so the cleanup never ran.
- **A workflow can return while a local activity that it started is open.** The worker runs the activity first. Before,
  the workflow task failed on every attempt.
- **`scope.cancel()` stops the open steps of a scope that the workflow no longer waits in**
  ([#747](https://github.com/durable-workflow/sdk-rust/issues/747)). Before, an activity, a timer or a child that was
  started in the scope ran on until the workflow awaited it. One case is left: if another open step of the scope was
  started in a shield, all of them still run on
  ([#764](https://github.com/durable-workflow/sdk-rust/issues/764)).
- **A cancellation scope opens at once beside a wait that was started and not awaited yet**
  ([#728](https://github.com/durable-workflow/sdk-rust/issues/728)). That is a wait for a signal, a condition or a message
  of a stream. Before, the scope only opened when the wait ended, so the steps in it didn't start until then. It needs
  Server 3.79.0 or later.
- **A workflow that waits for a signal its worker doesn't declare says so**
  ([.github#986](https://github.com/durable-workflow/.github/issues/986)). Nobody can send such a signal, so the run used
  to wait for ever without a word. Now the workflow task fails with `Error::UndeclaredSignal`, which names the signal,
  also if the workflow's code handles the error. The run goes on once a worker declares the signal with
  `declare_workflow_signals`. A wait that is already open isn't affected.
- **A replay compares the arguments of a child workflow too**, as it does for an activity. If they differ from the
  recorded ones, `Worker::changed_arguments` decides what happens.
- **A run that failed because an activity timed out or a group's activity failed can be redriven from that step.** Before,
  the failure named no step.
- **Replaying workflows with many condition waits or `next_signal` calls now scales linearly**
  ([#717](https://github.com/durable-workflow/sdk-rust/issues/717)). `recorded_condition_wait` previously scanned the
  entire history for every recorded condition wait (O(N²)). Condition-wait outcomes are now indexed in a single pass,
  and `WorkflowContext::signal_count`, `signal_at`, `update_count`, and `update_at` let condition predicates read the
  count or a single entry without cloning every prior signal or update.
- **Unanswered workflow-task control requests are retried while the task lease lasts**
  ([#663](https://github.com/durable-workflow/sdk-rust/issues/663)). If a connection to `cancellation-scopes/prepare`,
  `cancellation-scopes/deliver`, `cancellation-scopes/open`, `deliver-cancellation`, or workflow-task `history` refresh
  never answers (for example during a Server failover), a managed worker now bounds each attempt to 5 seconds and
  retries on a fresh connection while its task lease lasts—matching `checkpoint`—instead of dropping the task until the
  60-second lease expires and losing a cancelled scope's cleanup window.
- **A losing signal handle of a decided selection takes no more signals**
  ([#716](https://github.com/durable-workflow/sdk-rust/issues/716)). Previously, awaiting a losing signal handle from
  `select()` could return a signal that the next `wait_signal()` for the same name also returned, or wait indefinitely
  if the signal's `SignalApplied` event named no wait. Awaiting a losing signal handle now returns
  `Error::DurableOperationCancelled`, leaving subsequent signals of that name to `wait_signal()`.
- **A stopping worker runs an activity that the Server has started already**
  ([#765](https://github.com/durable-workflow/sdk-rust/issues/765)). If the answer to a poll arrived while the worker was
  finishing its other work, it gave up such an activity, which cost an attempt. With one attempt, the activity failed
  and had never run. That was so for an activity in the cleanup of a cancelled run and for one in a worker session. Now
  it runs in the time that the worker has for its shutdown.
- **A worker no longer ends after it was away for a while,** for example because its machine was asleep. If the Server
  had given it a task meanwhile and the answer got lost, the next poll was refused with `poll_cached_task_expired`, and
  the worker stopped with that error. Now it goes on.

## [6.18.1] - 2026-12-26

### Fixed

- **A cancelled run no longer stands still at a group that waits for all its members after one has failed.** That is
  `parallel_settled` with a failed member and another one that is still open. The worker didn't deliver the run's
  cancellation there, and it didn't accept a delivery that history already had. The fix needs Server 3.80.0,
  because older Servers refuse that delivery ([server#2252](https://github.com/durable-workflow/server/issues/2252)).

## [6.18.0] - 2026-12-25

**Workflows that wait for months:** an open run goes on after an upgrade to the next minor version. A
run that began two minor versions earlier may stop with an error. Before you upgrade, read
[Workflows that wait for months](https://durable-workflow.com/docs/deployment#long-waits).

**With this release, runs that began before Server 3.77.1 stop.** Let them end with a worker on
6.17.0, or continue them as new there, and update the SDK afterwards. Runs that 6.17.0 began go on.

- **A run that has waited for a condition, or has got a signal, an update or a message of a stream,**
  stops with this error, and so does a query of it, also after it has ended:

  ```text
  this run began before Durable Workflow Server 3.77.1, and this SDK can't read what it recorded then. Your workflow's code isn't the reason. Let the run end with a worker on SDK 6.17.0, or continue it as new there, and update the SDK afterwards
  ```

- **A run in which a condition was already true when the workflow reached it** may have no record of
  that. It stops with `recorded_command_mismatch` or `parallel_group_shape_mismatch`, as if the
  workflow's code had changed.
- **A run whose search attributes had spaces at the ends of a text** stops with
  `search_attribute_value_mismatch`.
- **Other runs from before Server 3.77.1** go on, for example one that has only run activities, child
  workflows and timers.

The run stays open in each case. Start a worker on 6.17.0 again, and it goes on where it was.

**An exported history that Server 3.76.0 or earlier wrote** can't be replayed any more if one of these
points applies to its run, or if the file has an empty map or a map with the keys `0`, `1` and so on.
The latter gives "portable history checksum verification failed".

### Changed

- **If a workflow is cancelled while it waits for a child workflow, the child is now cancelled as well.**
  Until now the child ran on unless you had set a `cancellation_policy`, and nobody waited for its
  result. The same goes for a child in a cancelled scope, and for the other children of a
  `parallel_cancel_remaining` group after one has failed. The default of
  `ChildWorkflowOptions::cancellation_policy` and of `CancellationPolicy` is now `TryCancel`.
  - **To keep a child running,** set `.cancellation_policy(CancellationPolicy::Abandon)`.
  - **Children that have already started** keep the policy they were started with.
  - **If the parent is terminated, fails or ends,** the child still runs on. `parent_close_policy`
    decides that, and its default stays `Abandon` (durable-workflow/.github#1002).
  - **With Server 3.78.0,** a run can stand still if a scope is cancelled while its child is already
    being cancelled by someone else, and the child's cleanup takes longer than the scope's. Server 3.79.0
    fixes that.
- **The remaining time of a cancelled scope can differ once, while you update the workers.** You can
  still replace them one by one. The Server will accept a scope's cancellation later than the end of
  the cleanup time, and send that end in a field of its own. `remaining()` and `deadline()` of the
  cancellation now read it. If a worker with an earlier SDK then replays such a run, it gets a time of
  up to one year there. A timer or a timeout that the workflow made from it keeps its recorded length.
  A run stands still only if the workflow decides by that time which step comes next, and only until a
  worker with this release gets it again.
- **The error of a local activity in a cancellation scope names `ctx.activity(...)`** as the call to use
  there. It used to say "a remote activity" (durable-workflow/.github#1011).
- **`Client::deregister_worker_registration` works only through the client that registered the worker,
  or a clone of it.** With Server 3.77.1 that was already so: any other client got HTTP 404. The new
  error `Error::WorkerNotRegisteredHere` now says so, and nothing is sent (#724).

### Fixed

- **A run could stand still if it was cancelled after it had started a step with `ctx.start(..)`.** The
  cancellation arrived at the started step, not at the step the workflow waited for, so the workflow
  never saw it. This is about any started step (activity, child workflow, timer, group or race) that the
  workflow wasn't awaiting. If the workflow waited for a timer in a cancelled scope, the run stood still
  as well. The cancellation now arrives where the workflow waits (#746).
  - **A step started outside a cancelled scope** runs on now. It used to be cancelled, because the
    cancellation arrived there.
  - **A started group or race that the workflow awaits after it has cancelled the scope itself** is now
    cancelled. Until now its steps ran on, and the workflow waited for them.
  - **A run that shows `Status: cancelled` and `Closed Reason: cleanup_timed_out` may lack its cleanup,
    for example a refund.** If the run itself was cancelled, the Server closed it when the time for its
    cleanup was over, ten minutes unless you set another. Look for such runs with `dw workflow:describe`.
    If `dw workflow:history` shows no step that starts after `CooperativeCancellationDelivered` or
    `CancellationScopeDelivered`, do by hand what the cleanup would have done.
  - **Terminate runs that stand still because only a scope was cancelled.** They stay open and don't go
    on with this release. `dw workflow:describe` shows `Status: waiting` and no `Wait Kind`, and no step
    starts after `CancellationScopeDelivered`. Start the run again if you still need its result.
  - **Runs that weren't cancelled yet** are not affected, also if 6.17.0 began them.
- **A run stood still or failed if a scope was cancelled first and then the scope or the run around it.**
  The inner cancellation now arrives first, then the outer one at the next step outside the inner scope,
  and the cleanup of both runs. A cleanup that is running in the inner scope isn't disturbed. Runs that
  6.17.0 left standing go on with this release, if the Server hasn't closed them yet: it closes a
  cancelled run when the time for its cleanup is over (#740).
- **A run stood still if the workflow started a step in a cancelled scope and went on before it awaited
  the step,** for example to cancel another scope. The worker's log said
  `cancellation_scope_pending_call_escaped`. The cancellation now arrives where the workflow awaits the
  step. A run that already stands still goes on (#754).
- **A run stood still if a message came for a started receive during another step.** Such a run now goes on
  as soon as a worker with this release gets its next task (#752).
- **The log says when the Server refuses the start of an activity,** for example because it was cancelled
  before it began: `the Server refused the start of an activity; this attempt doesn't run`. The warning names
  the activity, the run and the Server's reason. Until now such an activity just never ran.
- **A worker no longer ends after a long pause.** If a worker stood still for more than about a minute,
  for example in a paused virtual machine, and was just reporting a workflow task, `Worker::run` could
  return that request's error ("transport error … /complete"), and the process ended. It now registers
  again and goes on, as it already did when nothing was open (#743).
- **A timer in the cleanup of a cancelled scope made the run stand still** if it was to fire after the
  cleanup time, 30 seconds unless you set another. The worker's log said `cleanup timer changes its
  original delivery or authority ceiling`. This was about a timer that the workflow starts in that
  scope under `cancellation_shield()`, also in a parallel group. The run now goes on, and so does one
  that already stands still.
- **A run stood still if it cancelled a scope and couldn't reach the Server for the whole cleanup time.**
  The worker now sends the cancellation however late it is. Server 3.78.0 and earlier still refuse it
  then, and the run waits. The worker's log now says that the cleanup time of the scope is over
  (durable-workflow/server#2054).
- **A run stood still if it cancelled a scope while an activity in it was slow to stop.** This is about an
  activity with `CancellationPolicy::WaitCancellationCompleted` that takes more than 5 seconds to stop.
  The worker gave up after those 5 seconds, and the Server gave the workflow task out again only after
  the cleanup time. The worker now ends the workflow task properly, and the run goes on as soon as the
  activity has stopped (durable-workflow/server#2054).
- **A condition whose key or predicate identity began or ended with an invisible character such as
  `U+200B` stood still.** The Server records it without that character, and the replay then found
  another key. The worker now removes the same characters as the Server. A run that stands still for
  this reason goes on with this release.
- **A workflow that caught the error of a refused step got another error on replay,**
  `recorded_command_mismatch`. A run stood still if its next step depended on which error it was, and
  a result could contain the wrong text. This is about a child workflow with an empty task queue, a
  time limit of 0, 0 attempts or an empty retry policy, and a service call with an empty endpoint,
  service or operation. The workflow now gets the same error each time.
- **A cancellation scope didn't open, and the run stood still, without a word in the worker's log.**
  It happened if the run had read a message of a stream and then, directly before the scope, answered
  an update or recorded a side effect, a version marker, a memo or a search attribute. More than 100
  such steps before a scope did the same in any run, and so did cancelling the loser of a race. Mostly
  the Server helped after about four seconds, but not always. A run that still stands goes on after
  `dw workflow:repair <workflow-id>` (#726).
- **A cancelled run stood still with `cooperative_cancellation_call_mismatch`** if the workflow had
  awaited the loser of a race that already had its result, and its next step was cancelled. The
  same happened in a cancelled scope with the losers of two races. Such a run goes on with this
  release.
- **A workflow reads all waiting messages of a stream in one or a few workflow tasks,** and no longer
  one in each. For 1,000 waiting messages that took minutes (#718). The Server now also gives the run
  a task when a message of a stream arrives while the workflow does something else, as it does for a
  declared signal.
- **The error message of a local activity changed on replay** if it had spaces or line ends at its
  ends: the workflow first saw it without them, and with them later. A run whose next step depended on
  that text stood still. The workflow now sees the message as it was sent. A run that already
  stands still for this reason doesn't go on by itself (#732).
- **A run could stand still for up to 25 seconds while a worker stopped.** If the Server gave a stopping
  worker a task that was still on its way, or whose history it was still loading, the worker dropped the
  task without telling the Server. Another worker got it only when the first had finished its last
  activity. As long as a stopping worker runs something, it now does such a task or gives it back. An
  idle worker still stops at once (#741).
- **A local activity that ran while its worker was asked to stop ran twice.** The worker dropped it at
  once, and the next worker ran it again. With every deployment, a card could be charged twice, and
  history showed one charge. The worker now finishes local activities and queries within its 25
  seconds, as it already did with other activities. After that, the next worker runs them again (#736).
- **A run says rightly whether its cleanup worked.** A run that reached its time limit inside a
  cancellation scope closed with `timeout_cleanup.outcome: "failed"`, even if its cleanup finished. A
  cancelled run counted as cleaned up even if the cleanup gave up: it cancelled a scope of its own,
  and the workflow ended with that error. Now the cleanup only counts as finished if the workflow
  ends with the very error that it got for the run's cancellation or time limit. **To end the run
  after its cleanup, return that error unchanged.** An `Error::WorkflowCancelled` of your own, or that
  of another scope, counts as a failed cleanup.

## [6.17.0] - 2026-12-24

**This release needs Durable Workflow Server 3.77.1.** Stop all workers, update the Server, then
start the workers with this release. A worker doesn't start with an older Server and says which
version it found:

```text
This SDK needs Durable Workflow Server 3.77.0 or later. The Server at http://localhost:8080 is 3.76.0.
```

The message names 3.77.0, but that version was never published. Install 3.77.1.

**Some programs no longer compile with this release, above all those that cancel workflows.**
`cancel_workflow`, `cancel_workflow_run` and `WorkflowHandle::cancel` take other options and return
another answer.
`cargo update` installs 6.17.0 also where `Cargo.toml` says `6.16`. The table below names everything
that is gone or has changed.

**If you use `durable-workflow-laravel`, update it to 0.10.0 with this release.** 0.9.0 doesn't compile
with it.

**To stay on 6.16.0 for now,** keep Server 3.76.0 and pin the SDK in `Cargo.toml`. With
`durable-workflow-laravel` 0.9.0, add the same line:

```toml
durable-workflow = "=6.16.0"
```

**These public names are gone or have another type:**

| Gone | Use instead |
| --- | --- |
| `Error::WorkflowVersionUsageUnavailable`, `WorkflowMemoUpdatesUnavailable`, `SignalExternalWorkflowUnavailable`, `ChildWorkflowExplicitIdUnavailable`, `ServiceOperationsUnavailable`, `UpdateOutcomeReadsUnavailable`, `SignalWithStartUnavailable`, `ContinueAsNewTargetUnsupported`, `WorkflowStreamDirectivesUnavailable` | Nothing: Server 3.77.1 has all of these features. A worker reports an older Server with `Error::UnsupportedServer` when it starts |
| `WorkerProtocolVersion` and `ClientBuilder::worker_protocol_version` | Nothing: a worker always speaks the current protocol |
| `Worker::require_query_task_authority` | Nothing: a worker always checks that a query is still wanted |
| `WorkflowEnvironment::service_operations_supported` and `cancellation_scopes_supported` | Nothing: both are always on |
| The fields `workflow_signal_id`, `signal_name`, `signal_arguments`, `workflow_update_id` and `update_name` of `WorkflowTask` | The events `SignalReceived`, `SignalApplied` and `UpdateApplied` in `WorkflowTask::history_events` |
| `Worker::cooperative_cancellation`, `Worker::nexus_cooperative_cancellation`, `Error::CooperativeCancellationUnavailable` and `TestingError::CooperativeCancellationRequired` | Nothing: every worker lets a cancelled workflow clean up. Remove the calls |
| `Client::request_workflow_cancellation` and `request_workflow_run_cancellation`, `WorkflowHandle::request_cancellation`, `request_selected_run_cancellation` and `cancel_selected_run` | `Client::cancel_workflow` and `cancel_workflow_run`, `WorkflowHandle::cancel`. A refusal is now `Error::WorkflowCommandRejected` with `status` and `reason`, not `Error::Http`. The same goes for `cancel` of the Laravel integration, which passes the error on |
| `WorkflowCommandOptions` as the argument of `Client::cancel_workflow`, `cancel_workflow_run` and `WorkflowHandle::cancel` | `CancelOptions`. It has no `request_id`: to cancel again changes nothing |
| `WorkflowCommandResult` as the answer of these three | `WorkflowCancellationRequest`, with `workflow_id`, `run_id`, `duplicate` and `cancellation_request` |
| `WorkflowCancellationRequest::cancellation_request` as a `CancellationRequest` | An `Option` of it. `None` means that the run is closed without a cleanup |
| `CooperativeCancellationOptions` and its `cleanup_timeout_seconds` | `CancelOptions` and its `cleanup_timeout`, a `Duration` |
| `ParentClosePolicy::RequestCancel` | `ParentClosePolicy::RequestCancellation`: the child gets time to clean up |
| `ActivityOptionsErrorKind::EmptyRetryPolicy` | Nothing: an empty policy means `ActivityRetryPolicy::unlimited()` |
| The constants `WORKFLOW_VERSION_USAGE_CAPABILITY`, `CONDITION_WAIT_OCCURRENCE_IDENTITY_CAPABILITY` and `CONDITION_WAIT_OCCURRENCE_IDENTITY_MINIMUM_WORKER_PROTOCOL_VERSION` | Nothing: the worker asks for the Server's version |

**Runs that 6.16.0 worked on go on with this release**, with the same decisions and the same
time. A run whose last task was done by 6.15.0 or earlier can differ. Let such runs end first, or
upgrade to 6.16.0 before.

**A signal that a run skipped under 6.16.0 stays skipped after the upgrade.** The workflow has read a
later signal of the same name, but never the one before it. If it needs one more, it waits.

- **Which signals:** one that Server 3.76.0 gave to a wait that was already over, because the wait's
  scope was cancelled or its race was lost. This was seen in runs that got several signals of one
  name before their first task.
- **How to recognize it:** in the run's history, the signal's `SignalApplied` has the `sequence` of
  such a wait. It comes after that wait's `CancellationScopeDelivered` or its race's
  `SelectionResolved`. Not every such signal was skipped: check whether the workflow has read it.
- **What to do:** if the wait's scope was cancelled and the run still waits for the signal, send it
  again with a new request ID. With the old request ID, nothing happens. For a signal that went to a
  wait of a lost race, sending it again hasn't been tested. Check in the history whether the workflow
  has read it then.

**A run that 6.16.0 left waiting for a signal that is already there needs one more signal.**

- **Who is affected:** workflows that race two signals with `ctx.select` and then call `wait_signal`
  more than once for the signal that lost, if two signals of that name arrived after the race.
- **How to recognize it:** the run stays open at the second `wait_signal`. In its history, a
  `SignalApplied` with the `sequence` of the wait that lost comes after `SelectionResolved`.
- **What to do:** after the upgrade, send one more signal of that name with a new request ID. The run
  then reads the earlier one and goes on. `dw workflow:repair` doesn't help.

### Added

- `ActivityRetryPolicy::unlimited()`: no limit on the attempts, with your own waits or error types.
  Waits no longer need a number of attempts. Server 3.77.1 also retries an activity without a
  policy, after 1 second, then twice as long each time up to 100 seconds. For a step that must not
  run twice, use `ActivityRetryPolicy::new(1)`.
- The worker's log says when a failed activity runs again: "attempt 3 follows in 2 s". If it
  doesn't, the log says why.
- `Client::archive_workflow`, `archive_workflow_run` and `WorkflowHandle::archive` keep a closed
  run when the retention time of its namespace ends.
- `Worker::drop_cancelled_activities(true)`: the worker stops the code of a cancelled activity
  within about a second, by dropping its future. By default the code runs on until it sees the
  cancellation at its next heartbeat, or ends.
- `Client::list_workers`, `describe_worker`, `list_task_queues` and `describe_task_queue` show
  which workers are registered and how many tasks wait
  ([#635](https://github.com/durable-workflow/sdk-rust/issues/635)).

### Changed

- **Conditions:** a wait for a condition is one step in history, however many signals arrive
  before it is met. When it is met, the workflow goes on in the same task. A condition that is
  already true is recorded too.
- **Signals and updates:** `ctx.signals`, `ctx.updates` and the typed forms return what arrived
  before the workflow's next recorded step, in the run itself and in every replay. Before, a
  replay could see a signal earlier than the run had.
- **Updates:** a task first answers the open updates in their order, then the workflow goes on in
  the same task. An update whose handler cancels a scope is answered before the cleanup runs.
- **A cancelled workflow cleans up, without a setting.** Its open step returns an error for which
  `Error::is_cancellation()` is true, and the workflow can release what it holds. Before, that took
  `Worker::cooperative_cancellation(true)`. The
  [cancellation guide](https://docs.rs/durable-workflow/latest/durable_workflow/guide/cancellation/index.html)
  shows it.
  - A running activity goes on, and its next `ctx.heartbeat` returns
    `Error::ActivityExecutionAbandoned`. A worker with `cooperative_cancellation(true)` dropped the
    activity's future instead. Set `Worker::drop_cancelled_activities(true)` to keep that.
  - With the policy `TryCancel`, the default, the workflow doesn't wait for the activity. With
    `WaitCancellationCompleted` it waits until the activity has ended.
  - It also works with `Worker::local_activities(true)` and with payload protection. Neither could
    be combined with it before.
    With payload protection, the reason that workflow code gives when it cancels a scope isn't
    sent, so the workflow sees none. The worker's log says so once.
- **A cleanup that fails is named.** If a cancelled workflow returns another error than its
  cancellation, the run is still cancelled, with the reason `cleanup_failed`.
  `Error::WorkflowCancelled` then says which error it was, for example "the cleanup failed:
  RefundFailed: no account". For a clean end, return the cancellation unchanged. If you wrap it
  in an error of your own, it counts as a failed cleanup.
- **Worker sessions:** when a worker stops, the next worker takes over its sessions. A session that
  your code closes stays closed.
- **An activity can close its own session.** It then reports its end as usual. Before, its result
  was dropped, and the run stood still.
- **A worker whose tasks the Server gave to others goes on.** That happens when the Server hears
  nothing from it for a while, for example because the computer slept. The worker lets its running
  activities finish and report, then registers again. Before, it ended with
  `worker_registration_superseded`.
- **Each worker process needs its own worker ID.** If another process registers the same one, the
  first worker stops as on SIGTERM: its running activities get the usual time to finish and
  report. Its error now names the ID: "another process has registered the worker ID "orders-1", so
  this worker stops". Before, the error was the Server's `lease_credential_mismatch`. Without `Worker::worker_id`, every worker gets an ID of its own.
- **A local activity no longer runs twice because the Server was away for a few seconds.** The
  worker sends the end of a workflow task again until its lease is over, 60 seconds by default,
  and no longer only 5 times. A lease that it can't renew for a moment no longer stops the local
  activity that runs. `max_retries(0)` still turns the repeats off.
- **`cancel` gives the workflow time to clean up, `terminate` ends it at once.** Before, `cancel`
  ended it at once too.
  - `Client::cancel_workflow`, `cancel_workflow_run` and `WorkflowHandle::cancel` take
    `CancelOptions`, with a reason and the time for the cleanup. They return when the request is
    recorded, not when the run has ended.
  - `WorkflowHandle::cancel` cancels the run that the handle names. If the workflow has gone on
    in a later run, the Server refuses with `selected_run_not_current`. Before, it cancelled the
    current run. For that, use `Client::cancel_workflow`.
  - `cancellation_request` in their answer is an `Option` now. It is `None` if no worker had
    picked up the run yet. Then there was nothing to clean up, and the run is closed.
  - A run with more than 10,000 history events closes at once here too, without a cleanup. Let long
    workflows continue as new before that.
  - If the time for the cleanup is over, the run is cancelled too. `closed_reason` says
    `cleanup_timed_out`.
  - **What to do:** where a run has to stop at once, call `terminate_workflow` instead of
    `cancel_workflow`.
- **Search attributes keep the spaces at the ends of a text**, a keyword or a list item. Before, the
  SDK removed them. A search for `x` no longer finds a run whose value was given as `"x "`. If you
  don't want the spaces, trim the value in your program. Only a value that is over its limit because
  of the spaces still loses them. Runs that 6.16.0 began go on.
- `Worker::run_once` registers the worker if it isn't registered yet.
- `ActivityContext::heartbeat` no longer fails while the Server can't be reached. It returns
  `heartbeat_recorded: false`, and the activity goes on.
- **Cancellation** ends every open wait, also a race or a group with conditions, signals or child
  workflows ([server#2049](https://github.com/durable-workflow/server/issues/2049)).
- **`ctx.replay_now()`** follows one rule: it is the start of the run, then the time of the last
  recorded step that the workflow has waited for. The table in the
  [versioning guide](https://docs.rs/durable-workflow/latest/durable_workflow/guide/versioning/index.html)
  shows the time after each kind of step.
  - After a side effect, a local activity or a version marker it no longer returns
    `Error::ReplayClockUnavailable`. It keeps the time of the step before.
  - After a condition it shows when the condition was met.
  - It never goes back.
  - `CancellationContext::remaining()` counts from the same time.
- **`WorkflowEnvironment` retries activities like the Server:** without a policy again and again,
  and the waits move the test's clock. If an activity fails 100 times in a row and nothing else
  can end the wait, the test fails with `TestingError::ActivityKeepsFailing`. A test that expects
  a failure needs `.non_retryable(true)` on its error, or a policy with a number.
- `WorkflowEnvironment` refuses a race of two steps that the Server refuses, such as a signal and a
  timer, with `TestingError::UnsupportedRace`. Before, such a test passed and the real run stood
  still. Wait for the signal with a condition instead.
- The client no longer asks the Server for its features before a call. Signal-with-start,
  requests to cancel a workflow, version usage and an update's outcome each save a request.
- A Server built from source has version `0.0.0` and passes the worker's check.

### Fixed

- A changed option of a recorded step no longer stops the run
  ([#713](https://github.com/durable-workflow/sdk-rust/issues/713)). The type and the order of the
  steps have to match the history. For a step that is already recorded, its recorded options
  apply, also when it is cancelled later. The change applies to steps that begin afterwards.
  - **Who is affected:** whoever changed one of these options and restarted the worker while runs
    were open. It doesn't matter whether the step was still open or already done.
  - **How to recognize it:** the runs stay open, and the worker's log asks you to repair them. It
    names one of these errors:

    | Changed option | Error in the log |
    | --- | --- |
    | Task queue of an activity | `activity_task_queue_mismatch` |
    | Cancellation policy of an activity | `activity_cancellation_policy_changed` |
    | Worker session of an activity | `activity_worker_session_mismatch` |
    | Parent close policy or cancellation policy of a child workflow | `child_workflow_policy_changed` |
    | Duration of a timer | `timer_delay_mismatch` |
    | Time limit of a condition or of `next_signal` | `condition_wait_timeout_mismatch` |
    | Failure policy of a group, unless it waits for all members | `parallel_group_policy_changed` |
    | Shield of a cancellation scope | `cancellation_scope_opening_changed` |

    In a cancelled scope, the error can be `cancellation_scope_call_mismatch` instead.
  - **What to do:** update as above. Runs that stand still go on by themselves. They need no
    `dw workflow:repair`.
  - Another workflow ID of a child, or another key or predicate identity of a condition, still
    stops the run: that is another child or another condition. Put such a change behind
    `ctx.patched`.
- A cancelled run could stand still instead of cleaning up:
  - when the cancellation arrived while a worker had the task in which a condition became true.
    The condition now counts as passed, also as the winner of a race, and the next step gets the
    cancellation. The same goes for a local activity: what it did stays in the history. One that
    stops because of the cancellation records nothing.
  - when a race or a group was open in a shielded scope. It now goes on, and the first step
    outside of the scope gets the cancellation.
  - when its cleanup opened a cancellation scope. The task failed with "cancellation scope
    execution is unavailable" on every retry, until the time for the cleanup was over.
- In a cancellation shield, `cancel` on a scope that was opened in that shield had no effect, and
  the wait in the scope went on until it ended by itself
  ([#658](https://github.com/durable-workflow/sdk-rust/issues/658)). A shield now holds back only
  a cancellation that comes from outside it: of the run, or of a scope around the shield. Scopes
  that a run opened in a shield before the upgrade stay as they are.
- A run that was cancelled between two steps in a scope could stand still with
  `cooperative_cancellation_call_mismatch`, for example after a shield in that scope. Its cleanup
  didn't run.
- **Staged patches: a run stood still after most kinds of step.** This only affects workers with
  `Worker::supported_patch_ids` on a Server with `DW_WORKFLOW_TURN_ENROLLMENT=true`.
  - **After which steps:** a child workflow, a signal to another workflow, a Nexus call, a race,
    or a group. With `DW_GROUPED_WORKFLOW_TURN_INPUT_AUTHORING=true` as well, a single group of
    activities worked, but two at the same time didn't.
  - **How to recognize it:** the worker's log says `workflow_turn_mismatch` and "the run waits until
    you repair it". For two groups at the same time it can say instead that the Server refused the
    task with HTTP 422, "The commands field is required".
  - **What to do:** update. These runs then go on by themselves and need no `dw workflow:repair`.
    `DW_WORKFLOW_TURN_ENROLLMENT` alone is enough now.
  - A run that took the old branch by mistake stays on it.
- **Message streams: a run could stand still, or not get a message.**
  - **Who is affected:** workflows that call `receive` or `receive_one`, in two cases. A message
    arrived while the workflow waited for something else, such as a condition: the workflow never
    read it. Or two messages arrived right after each other: the next replay failed.
  - **How to recognize it:** the run stays open although its message has arrived.
  - **What to do:** update. After two quick messages, the runs go on by themselves. A run that waits
    for a message from before goes on when one more message arrives on the same stream, and then
    reads both in order. `dw workflow:repair` doesn't help there.
- **`wait_signal` in a cancellation scope: a run stood still if the signal was already there.**
  - **Who is affected:** workflows that call `wait_signal` on a scope's context for a signal that
    arrived earlier, for example during a timer.
  - **How to recognize it:** the run stays open after the next step. Its history has a
    `SideEffectRecorded` where the workflow took the signal.
  - **What to do:** update. These runs go on by themselves.
- **A cancelled run stood still if its cleanup waited for a signal.**
  - **Who is affected:** workers with `Worker::cooperative_cancellation(true)`, for workflows that
    are cancelled while they wait in `next_signal`, and whose cleanup calls `next_signal` or
    `wait_signal`.
  - **How to recognize it:** the last step in the history is `CooperativeCancellationDelivered`, and
    the signals that arrive afterwards change nothing.
  - **What to do:** update. These runs go on by themselves, and the cleanup gets the first signal.
- **Long runs replay faster.** A replay decodes the arguments of each signal and update once. It took
  0.4 s of CPU time for a run that waited 2,000 times in a condition with `ctx.signals` or
  `ctx.updates`, and 0.2 s with `next_signal`.
- **An error without a message** could keep a run from going on. It concerns an `ActivityError` whose
  message is empty or only spaces, from a local activity or an update handler: the task failed on
  every retry. The message now names the type: "shop.out_of_stock was returned without a message."
  The type, the details and `non_retryable` of an activity's error stay. Runs that stand still go
  on by themselves.
- With payload protection on, a run stood still at a local activity, a signal to another workflow,
  a Nexus call, a write to a workflow stream or a read from a message stream, and its task was tried
  again without end. The run now ends at that step, with an error that names it. Compensation for
  earlier steps doesn't run. A run that read a message stream before protection was turned on goes
  on with that stream.
- With payload protection on, `ctx.heartbeat` with details returned an error, and an activity that
  passed it on with `?` failed in every attempt. The heartbeat is now sent without the details, the
  worker's log says so once, and the activity goes on. A later attempt gets no details.
- With payload protection on, an activity's error is reported without its details, as before. The
  worker's log now says so once.
- With payload protection on, a client refuses the answer to a query or an update, or the result of
  a workflow, that names another workflow, run, query or update than the one it asked for.
- `WorkflowHistory::from_export` takes the start of the run from the export, so a workflow that
  reads the clock before its first step sees the same time as in the run itself. It could be a
  millisecond off.
- Exported history files with an empty map are accepted. Since 3.0, the Server computes a wrong
  checksum for them. So the SDK refused them with "portable history checksum verification failed",
  although nobody had changed them.
  - **Who is affected:** anyone who downloads a history with `export_portable_workflow_history`
    or reads one with `WorkflowHistory::from_portable_export`. It happens with the files of every
    Server from 3.0 to 3.76.0, if they hold an empty map (`{}`), for example in an argument or in
    a memo.
  - **Why:** those Servers compute the checksum as if an empty map were `[]`. Server 3.77.1 computes
    it over the file as it is. The SDK accepts both. A changed file still fails.
  - **What to do:** update the SDK and use the same file again. It needs no new export.

### Known problems

- Reading a message stream is slow while many messages wait
  ([#718](https://github.com/durable-workflow/sdk-rust/issues/718)). It was the same in 6.16.0.
  - **Who is affected:** a workflow that calls `receive` or `receive_one` on a stream that already
    has many messages.
  - **How to recognize it:** each waiting message takes a workflow task of its own, also with a
    larger batch. With 1,000 waiting messages, that took 6 minutes, and 4 minutes with a sticky
    cache. In 6.16.0, it took 7 and 5 minutes. All messages arrive, once each and in order.
  - **What to do:** let fewer messages wait. Or send them as a signal that the worker declares with
    `Worker::declare_workflow_signals`: then one task reads all that wait. A signal that isn't
    declared is as slow as a stream.

## [6.16.0] - 2026-12-23

**A signal that leaves a condition false no longer breaks its race, and the clock moves on with
a signal.** Upgrade all workers of a task queue together.

### Fixed

- A race in a cancellation scope couldn't be cancelled after a signal
  ([#701](https://github.com/durable-workflow/sdk-rust/issues/701)).
  - **Who is affected:** workflows, since 6.4.0, that use `select` or `join` in a scope with a
    condition, and get a signal that leaves the condition false. After that, a cancellation
    failed the workflow task, and the cleanup didn't run.
  - **How to recognize it:** the run stays open after the request to cancel it, and the worker
    logs `cancellation_scope_membership_changed`.
  - **What to do:** upgrade, then run `dw workflow:repair <workflow-id>` before the time for the
    cleanup is over. The workflow then gets its cancellation and cleans up.
- In `select` and `join`, the time limit of a condition started again with every signal that left
  it false, so it could go on for ever
  ([#702](https://github.com/durable-workflow/sdk-rust/issues/702)). In waits that begin with
  this release it keeps its time. A wait that is already open goes on as it began. It needs no
  repair.

### Changed

- After `wait_signal`, `ctx.replay_now()` shows when the signal arrived. Before, it showed the
  time of the step before the wait, so a deadline check after an approval could use a time from
  days ago ([.github#957](https://github.com/durable-workflow/.github/issues/957)). A run that is
  already past such a read keeps its time.
- You can change the retry policy and the timeouts of an activity while runs are open. The
  change applies to activities that start afterwards. Before, a run that was past the activity
  failed its task with `activity_retry_policy_mismatch`. Such a run needs
  `dw workflow:repair <workflow-id>` after the upgrade.

If you go back, go back to 6.15.0. It can't continue a race with a time limit that began with this
release and has had a signal: the Server refuses its tasks with `condition_wait_occurrence_mismatch`
until a worker with this release takes them.

### Removed

- The programs `durable-workflow-memo-restart` and `durable-workflow-replay-conformance`.
  They were test tools for the SDK itself, and because of them crates.io suggested
  `cargo install durable-workflow` instead of `cargo add durable-workflow`.

## [6.15.0] - 2026-12-23

**The compiler warns about a forgotten `.await`, and errors are readable when `main` returns
them.** This is also the release to roll back to when a later one moves the clock to a signal.

### Changed

- The compiler warns when a workflow step is never awaited, for example
  `ctx.activity("charge", order);` without `.await`. Such a step doesn't run, and the workflow
  goes on without it. A build that turns warnings into errors stops there. Write
  `let _ = ...` to leave a step out on purpose
  ([.github#959](https://github.com/durable-workflow/.github/issues/959)).
- `{:?}` of `Error::Http` and `Error::Transport` prints the same text as `{}`. Rust shows it
  when `main` returns an error, so a program without a Server now ends with `can't connect, is
  the Server running there?` instead of the HTTP client's internal structure. `{:#?}` still
  prints the structure. All other errors print what they did, because a workflow can pass
  that text to its next step.
- The text of an HTTP error leaves out `control_plane`, the Server's description of its
  protocol. The error's `body` still has it.
- The worker understands runs of a later release, in which `ctx.replay_now()` shows after
  `wait_signal` when the signal arrived. In this release's own runs it still shows the time
  before the wait. If you roll back from that later release, go back to this one or a newer
  one ([.github#957](https://github.com/durable-workflow/.github/issues/957)).

## [6.14.0] - 2026-12-23

**A worker survives a Server that restarts or was replaced, and a computer that slept.**

- **Who is affected:** every worker that runs while its Server, or a proxy in front of it,
  restarts; while its Server starts with an empty database; or that the Server hasn't heard
  from for more than a day.
- **How to recognize it:** `Worker::run` ended with `worker_not_registered`, or with a
  transport error that says `error decoding response body`, and your program with it.
- **What to do:** upgrade the workers. You can remove your own code that starts the worker
  again after this error.

### Changed

- A worker registers again if the Server no longer knows it, and logs one line. A running
  activity goes on, and its result is offered to the Server. The sticky cache is emptied. If
  the Server forgets the worker again within 3 minutes, the worker waits longer each time, up
  to a minute. If the Server refuses the new registration, `run` returns that error
  ([.github#954](https://github.com/durable-workflow/.github/issues/954)).
- The same happens if the Server says so while the worker finishes a workflow task, which
  Servers from 3.76.0 on do. The worker drops the task, and the run waits until the Server
  sends it again.
- If the Server has no record of an activity whose result it gets, the worker says so in one
  warning. It used to log two errors, and one said that the activity had failed.
- A worker whose registration the Server doesn't accept any more asks for queries once a
  second. It used to ask again at once.
- A running worker logs one line when it loses the Server and one when the Server answers
  again. It used to log each failed attempt. An outage that lasts is still repeated as an
  error, after a minute and then every five minutes, now once for the whole worker.

### Fixed

- A worker ended when the connection broke in the middle of the Server's answer. Now it
  sends the request again with the same identity, and so does a client that waits for a
  result. A refusal such as 401 stays one, even if its text broke off
  ([#691](https://github.com/durable-workflow/sdk-rust/issues/691)).
- In `WorkflowEnvironment`, `ctx.replay_now()` works after a child workflow. It returned
  `ReplayClockUnavailable`. Workers aren't affected.

## [6.13.0] - 2026-12-23

**`ctx.replay_now()` works on workers that accept cancellations, and tests without a
Server can run every kind of step.**

- **Who is affected:** every worker with `cooperative_cancellation(true)` whose workflows
  call `ctx.replay_now()`.
- **How to recognize it:** the call returns `ReplayClockUnavailable`, also in runs that
  nobody cancelled.
- **What to do:** upgrade the workers. If your workflow handles that error and goes on with
  another value, its open runs now read the recorded time. Let them finish before you
  upgrade, or keep the old value behind a
  [patch](https://rust.durable-workflow.com/durable_workflow/guide/versioning/index.html).

### Fixed

- `ctx.replay_now()` returns the time of the last recorded step on such workers too. Only
  right after a cancellation arrives is it unavailable, until the next step of the cleanup
  ends ([#686](https://github.com/durable-workflow/sdk-rust/issues/686)).
- In `WorkflowEnvironment`, an activity's failure keeps its `causes()`, a child workflow can
  have a workflow ID, and the group policies that the worker asks for work.

### Added

- `WorkflowEnvironment` runs workflows with signals, `select`, conditions, child workflows,
  continue-as-new, activity timeouts, signals to other workflows and the cancellation of the
  run. Until now it refused them. The run has its own clock, so a timer of an hour takes no
  time and a signal can come before or after it: `signal`, `signal_after`, `cancel`,
  `cancel_after`, `start_time`. `mock_child_workflow`, `activity_never_finishes`,
  `child_workflow_never_finishes`, `external_signal_outcome` and `sent_signals` complete it.
  [How to test workflows](https://rust.durable-workflow.com/durable_workflow/guide/testing/index.html)

## [6.12.0] - 2026-12-23

**A race that is already decided when it begins ends at once.**

- **Who is affected:** every release, if a workflow uses `ctx.select` or
  `ctx.select_keyed` with a signal or a condition, and the signal arrives before the race
  begins, for example during the activity before it.
- **How to recognize it:** the workflow reports that the time is up although the signal
  came in time, or it waits until the child or activity in the race ends. The run's
  history has `SignalReceived` before `ConditionWaitOpened` or `SignalWaitOpened`, and
  nothing that ends this wait.
- **What to do:** upgrade the workers. A run that already waits in such a race goes on
  when the other member ends, or when you send the signal again.

### Fixed

- If a member of a race is decided when the race begins, it wins at once, the first one
  in the list if there are several: a signal that has arrived, also one that the Server
  hasn't delivered yet, or a condition that is true. The race then starts nothing.
  Awaiting the handle of another member starts it, and cancelling it does nothing. The
  worker records which member won, as a side effect in the run's history. A race that an
  earlier release has opened replays as it was recorded. Upgrade all workers of a task
  queue: 6.11.1 can't replay a run after such a race
  ([.github#942](https://github.com/durable-workflow/.github/issues/942)).

### Added

- `Error::is_cancellation()` is true for all three errors that stand for a cancelled run
  or scope. A cleanup that matched only `WorkflowCancellationRequested` never ran on a
  worker with `cooperative_cancellation(true)`. The guide has a page on cleaning up a
  cancelled run ([#682](https://github.com/durable-workflow/sdk-rust/issues/682)).

## [6.11.1] - 2026-12-23

**`ctx.wait_signal()` no longer misses a signal that arrives before the workflow
reaches the call.**

- **Who is affected:** every release, if a workflow does something first and then
  calls `wait_signal`, and the signal arrives in the meantime, for example during an
  activity or together with the start. `next_signal` was not affected.
- **How to recognize it:** the run waits for a signal that its history already has.
  Or its tasks fail with `recorded_command_mismatch`, although you didn't change the
  code.
- **What to do:** upgrade the workers. Then free the runs that are stuck. If the tasks
  fail with `recorded_command_mismatch`, run `dw workflow:repair <workflow-id>`. If the
  run waits for the signal, send the signal again.

**Two workers that start at the same moment no longer replace each other.** The
default worker ID was made of the process ID and the time in milliseconds. So two
workers of one process, or in two containers, could get the same ID and stop with
`task_queue_mismatch`, `worker_not_registered` or `lease_credential_mismatch`. The
ID now has a random part. If you set `worker_id`, nothing changes.

### Fixed

- `wait_signal` returns the next signal of its name in the order in which the run
  received them, also when it arrived before the call. If it opens no wait, the
  worker records which signal it returned, as a side effect in the run's history. A
  wait that an earlier release has opened stays as it was recorded. A race or group
  with `ParallelOperation::signal` behaves as before
  ([#680](https://github.com/durable-workflow/sdk-rust/issues/680)).
- The default worker ID is unique.

## [6.11.0] - 2026-12-22

**A worker that stops no longer loses the result of a finished activity without a
word.**

- **Who is affected:** every release, when a worker is stopped with `run_until`
  while the Server is slow, away or under storage pressure.
- **How to recognize it:** the activity finished, but its history says
  `ActivityFailed` with the reason `worker_deregistered`. No error of the
  worker named the activity, and `run_until` could return `Ok`.
- **What to do:** upgrade the workers. An affected activity ran again if its retry
  policy allowed it. If not, check whether its work is done before you start a new
  run.

**Replay tests now find a step whose arguments changed.** After a field of a
workflow's input is renamed, an open run reads the field as empty and gives its
next activity an empty value. No replay test noticed.

**A replay test that passed can now fail** with `activity_identity_mismatch`. The
message shows the step, the recorded value and the new one. If you changed the
arguments on purpose, accept it with
`env.accept_changed_arguments(["charge"])`. Running workers behave as before.

### Added

- `WorkflowEnvironment::replay` compares the arguments of activities, local
  activities and signals to other workflows with the recorded ones, by the same
  rules as the other SDKs. `accept_changed_arguments` names activities and signals
  whose arguments may change. `ReplayReport::arguments_not_compared` names the
  steps whose recorded arguments can't be read
  ([.github#879](https://github.com/durable-workflow/.github/issues/879)).
- `Worker::changed_arguments(ChangedArguments::Warn)` logs such a step of a running
  workflow, and `Block` holds the run. The default is `Off`.

### Fixed

- A stopping worker repeats the report of a finished activity until its shutdown
  time ends, and for at least 5 seconds, also under storage pressure. A request
  without an answer is repeated after 10 seconds. If the Server never takes the
  report, `run_until` logs and returns an error that names the activity, its
  workflow and the last failure. A warning names an activity that is still running
  when the shutdown time ends. The worker waits at most 10 seconds for the Server
  to confirm its end
  ([.github#933](https://github.com/durable-workflow/.github/issues/933)).
- Messages of the first hour say what to do. A wait that ends before the run names
  the workflow and `WorkflowResultOptions::timeout`. After a changed workflow, the
  worker names `patched` and `dw workflow:repair` instead of promising that the
  Server sends the task again. A failed activity without a retry policy says that it
  doesn't run again. `tokio::time::sleep` in a workflow leads to `ctx.sleep`. An
  HTTP error no longer prints all capabilities of the Server.

### Changed

- The README is short: what the SDK is, the first workflow and a worker that runs for
  good. Its other subjects have a page each in the new module
  [`guide`](https://rust.durable-workflow.com/durable_workflow/guide/), or are in the
  [main documentation](https://durable-workflow.com/docs/polyglot/rust/).
- Arguments of a signal to another workflow are compared by the same rules: `2`
  equals `2.0`, and a null field equals a missing one. The error names the places
  that differ and no longer contains the values.
- `ActivityFailure::lease_loss_reason` recognizes a lost worker by the
  `failure_reason` that the Server records, no longer by the name of an exception
  class. The reason is also in the new field `ActivityFailure::failure_reason`. A
  `failure_reason` inside `exception` no longer counts, so a test that builds such
  a failure sets the new field. A history that has only the class name is still
  recognized
  ([server#2114](https://github.com/durable-workflow/server/issues/2114)).

## [6.10.1] - 2026-12-22

**A client that waits for a result now outlasts a short outage of the Server.**

- **Who is affected:** every release, when the Server restarts or the connection
  breaks while your code waits in `result`, `result_typed` or one of the other
  result methods of a `WorkflowHandle`.
- **How to recognize it:** the wait ended with `Error::Transport` or with an
  `Error::Http` of status 502, 503 or 504, although the workflow went on and
  completed.
- **What to do:** upgrade the client. The workflow itself isn't affected, and
  waiting for the same workflow ID again returns its result.

### Fixed

- The client repeats a read that the Server didn't answer, or answered with 429,
  502, 503 or 504, until the `timeout` of your `WorkflowResultOptions`. The delays
  grow from 0.5 to 5 seconds, or are as long as the Server asks for. One warning
  says that the client keeps asking. If the Server is still away at the timeout,
  the error is `Error::WorkflowTimedOut` and says for how long. Every other
  refusal, such as 401, 403 or 404, ends the wait at once, as before.
- `update_outcome`, which waits for the outcome of an accepted update, repeats its
  read in the same way: for as long as its wait timeout, or for 5 minutes without one.

### Added

- `stop_signal()` waits for SIGTERM or Ctrl+C. With
  `worker.run_until(durable_workflow::stop_signal()).await`, a worker finishes its
  running tasks before its process ends. With `worker.run().await`, the process
  ends at once on these signals, and a running activity starts again only after its
  lease ends.

## [6.10.0] - 2026-12-22

**A step that the worker can't run is no longer an error in your workflow.** This
is for workflows that use cancellation scopes.

- **Before,** the workflow got an `Error::CancellationScopeExecutionUnavailable` or
  an `Error::CancellationScopeMemberRefused`, for example when it opened a scope on
  a worker without `cooperative_cancellation(true)`, or called a local activity in a
  scope. Code that handles errors took that for a failure: a saga compensated steps
  that had succeeded.
- **Now,** the workflow task fails, the worker logs the reason, and the Server
  retries the task. A worker that can run the step goes on with the run.
- **If you caught the error on purpose,** for example to go on without a scope,
  remove that code. The run now waits at this step until a suitable worker or
  changed workflow code takes over.

**Before you upgrade,** finish or terminate the open runs that use cancellation
scopes. Workflows without scopes need nothing: their histories replay the same
way.

**The first start is easier.** The README's first workflow starts a Server with
one Docker command, runs as written and works on every further run. Workers and
clients say what they are doing and what went wrong.

### Added

- A worker logs that it started, with its Server, namespace, task queue,
  workflows and activities, and logs every failed activity attempt.
- Without a `tracing` subscriber, the worker writes its start, failed activities,
  failed workflow tasks and an unreachable Server to standard error. Before, such
  an application saw nothing.

### Changed

- The text of an error says what to do when the Server can't be reached, when the
  token is missing or wrong, and when the workflow ID is already used. The text of
  `Error::WorkflowFailed` has the message that the workflow failed with.
- A client that waits for a result says when no worker can take the run's next
  task, for example `no worker on the task queue "hello" runs the workflow type
  "greter" yet; its workers run "greeter"`. A mistyped workflow type, activity
  type or task queue looked like a slow run. The warning comes after 5 and 30
  seconds, and the timeout error repeats it
  ([.github#921](https://github.com/durable-workflow/.github/issues/921)).
- A result arrives sooner. The client first reads after 50 milliseconds and slows
  down to `poll_interval`, instead of waiting half a second each time.
- A step that the worker refuses in a cancellation scope, or a scope that it can't
  open, fails the workflow task instead of returning an error to the workflow or
  the update handler
  ([.github#917](https://github.com/durable-workflow/.github/issues/917)).
- A running worker no longer stops at the first request that the Server refuses
  with 401 or 403. It logs an error and tries again, and stops when one kind of
  request has been refused for 5 minutes. `run` then returns the new
  `Error::WorkerTokenRefused`, which names the route and the status. The new
  `Worker::refused_token_timeout` changes the time. At startup, a refusal still
  stops the worker at once
  ([.github#911](https://github.com/durable-workflow/.github/issues/911)).

### Fixed

- A short outage of the Server no longer ends the activities that a worker with
  `cooperative_cancellation(true)` is running. The worker checks once a second
  whether it still owns an activity, and one failed check stopped the activity,
  which then ran again from the start. It now goes on while its claim lasts. A
  heartbeat without an answer returns `heartbeat_recorded: false`
  ([.github#924](https://github.com/durable-workflow/.github/issues/924)).
- A cancelled activity repeats the confirmation that it has stopped. It was tried
  once, and without it a run that waits for the stop waited until its cleanup time
  was over.
- Starting an activity survives a slow Server. The worker gave up after two tries
  of 3 seconds, and the attempt was lost although the activity never ran. It now
  waits 10 seconds per try and repeats the request until the reservation ends.
- A new step in a cancelled scope returns the scope's cancellation at once. Before,
  the Server refused the step when the code went on in the scope, for example
  because an activity had completed just before the cancellation, and the run got
  stuck without its cleanup. Shielded cleanup that starts after the cancellation
  works for every kind of step, and in a new scope too. A workflow that tries more
  than 1,000 steps in a cancelled scope fails its task with an error that names the
  scope ([.github#916](https://github.com/durable-workflow/.github/issues/916)).

## [6.9.4] - 2026-12-22

A patch release for cancelled runs that never clean up, and for queries that
fail although nothing is wrong with the run.

**Who is affected:**

1. every release with cancellation scopes, when workflow code opens a scope
   inside another one, and the outer scope is cancelled before the next step in
   the inner scope starts. The run gets stuck and its cleanup never runs.
2. every release with cooperative cancellation, when a run is cancelled while it
   waits for an activity with `CancellationPolicy::WaitCancellationCompleted`,
   and the activity ends without having noticed the cancellation, for example
   because it sends no heartbeat. The run closes at the end of its cleanup time,
   without the cleanup.
3. every release with replayed queries. A query of a run that ended with an
   error always fails. A query also fails when it arrives just before the
   workflow opens a scope, or while a cancelled activity is still stopping. A
   query that panics leaves its caller waiting for about 30 seconds.

**How to recognize an affected run:**

1. The run stays `waiting`, the worker logged
   `cancellation_scope_membership_changed` for it, and its history ends with
   `CancellationScopeDelivered`.
2. The history has `ActivityCancelled`, but neither
   `ActivityCancellationAcknowledged` nor `CooperativeCancellationDelivered`
   after it.

**What to do:** upgrade every worker. A run of the first kind also needs a
repair **within its cleanup time**, with
`Client::repair_workflow`. It then cleans up and goes on. The cleanup time of a scope is 30 seconds unless you set another one with
`cancel_with_cleanup_timeout`. For the queries, ask again after the upgrade.

Histories that replay on an earlier release replay the same way on this one.

### Fixed

- A step in a scope takes the cancellation of a scope around it, also when the
  step was never sent. Before, replay refused such a history with
  `cancellation_scope_membership_changed`
  ([#662](https://github.com/durable-workflow/sdk-rust/issues/662)).
- The worker acknowledges that a cancelled activity has stopped when the Server
  refuses the activity's result because of the cancellation, so the run's
  cleanup starts
  ([#661](https://github.com/durable-workflow/sdk-rust/issues/661)).
- A replayed query answers for a run whose workflow returned an error: a failed
  run, or a cancelled run that returned its cancellation request after the
  cleanup. Before, it was refused with `query_workflow_state_unavailable`
  ([#656](https://github.com/durable-workflow/sdk-rust/issues/656)).
- A replayed query answers when the workflow is about to open a cancellation
  scope, and while a cancelled activity is still stopping. It sees the state of
  the workflow at that point
  ([#664](https://github.com/durable-workflow/sdk-rust/issues/664)).
- A query whose code panics is refused at once with `query_rejected` and the
  panic's message
  ([#665](https://github.com/durable-workflow/sdk-rust/issues/665)).

## [6.9.3] - 2026-12-22

A patch release for short activities on an idle worker, for cancelled runs, and
for activities that run while the worker loses its registration.

**Who is affected:**

1. every worker from 4.22.0 to 6.9.2 that runs activities with a
   `start_to_close_timeout`, a `heartbeat_timeout` or another timeout near or
   below its poll timeout, which is 30 seconds by default. When the worker had
   been idle for longer than the activity's timeout, it dropped the activity
   without running it, and the attempt timed out. If the timeout was a little
   longer than the idle time, the activity got only the rest of it.
2. every release that can open a cancellation scope, when the scope opens after
   the run's cancellation was requested. The run closes without its cleanup.
   **You also need Server 3.75.0.** On 3.74.0 and earlier nothing changes: the
   task is retried, without a cleanup.
3. every worker up to 6.9.2 that runs an activity when it loses its
   registration, for example because another worker took over one of its
   workflow tasks during an outage. `run` ended at once, and the activity's
   result was lost.

**How to recognize an affected run:**

1. The history has `ActivityTimedOut` for a short activity after a quiet time
   on its task queue, and nothing shows that the activity's code ran. The worker
   logs no warning.
2. The run's cancellation is requested, and the worker logs `a workflow task
   failed` with `cancellation_scope_run_not_active`.
3. The worker ended with `worker_registration_superseded`,
   `stale_worker_registration` or `lease_credential_mismatch`, and an activity
   that it was running failed or started again.

**What to do:** upgrade every worker. If you can't upgrade at once, shorten
`Worker::poll_timeout`: together with the time that an activity needs, it must
stay below the activity's timeouts. A run that failed because an activity timed
out stays failed; start it again. A run of the second kind continues on Server
3.75.0 if its cleanup time isn't over. If you have activities that must
not run twice, check those that ran on a worker that ended this way.

Histories that replay on an earlier release replay the same way on this one.

### Fixed

- An activity's deadlines are measured from when the poll's reply arrives, not
  from when the poll was sent. An idle worker no longer takes an activity for
  expired before it starts
  ([#653](https://github.com/durable-workflow/sdk-rust/issues/653)).
- A workflow can open a cancellation scope after its run's cancellation was
  requested and before it is delivered. The scope takes the run's cancellation
  at the first wait inside it, unless it is shielded. **This needs Server
  3.75.0.** Server 3.74.0 and earlier refuse the scope: the Server then retries
  the workflow task with a growing delay, and the run closes without its cleanup
  when its cleanup time is over. After an upgrade to Server 3.75.0 within that
  time, the run continues.
  Before, 6.9.2 retried the task on every Server version, and 6.9.1 and earlier
  ended the worker process
  ([#644](https://github.com/durable-workflow/sdk-rust/issues/644)).
- When the Server no longer accepts a worker's registration, the worker lets
  its running activities finish and report, and then `run` ends with the same
  error as before. That happens after an outage in which another worker took
  over one of its workflow tasks, or when another process registers the same
  worker ID. Before, `run` ended at once and dropped the activities. The Server
  then counted each one as failed when its lease ended, and started it again
  only if its retry policy allowed that. **If the worker ID was taken, the
  results are kept only on Server 3.75.0**; earlier Servers refuse them.
  The same applies when the Server drains the worker's build.
  Restart the worker when `run` returns an error, as before
  ([#638](https://github.com/durable-workflow/sdk-rust/issues/638)).

## [6.9.2] - 2026-12-22

A patch release. One faulty workflow or activity no longer stops the whole
worker, and a scope can be cancelled while its workflow waits at a `select`.

**Who is affected:** every worker up to 6.9.1. `run` and `run_until` ended,
and every other run on that worker stopped with them, when

1. workflow code panicked, or the Server refused a command, for example a
   queue name that is too long;
2. cooperative cancellation is on, and a workflow's code no longer matches a
   run's history;
3. a cancellation scope was cancelled while its workflow waited at a `select`;
4. a timer, an activity or a signal woke a workflow while the worker was
   handling an update for it; or
5. the Server refused to let the worker start one activity.

**How to recognize it:** the worker process ends with an error, and often ends
again after a restart, because it gets the same task.

**What to do:** upgrade every worker. The other runs continue. The log now
names the workflow, the run and the error of each failed task, with the text
`the worker keeps running`. Then, for the faulty run:

- After a panic or a refused command, the Server retries the task with a
  growing delay. Fix the code and deploy it, and the run continues.
- When the code no longer matches the history, the Server blocks the run, as
  it already did with cooperative cancellation off. Deploy matching code, then
  repair the run.
- A run whose scope was cancelled at a `select` continues on its own, if the
  new worker takes it within the scope's cleanup time. That is 30 seconds
  unless you set it. After that the run keeps waiting, and you have to
  terminate it. The log then names it with `a workflow task was not finished`.

### Fixed

- An error or a panic in one task fails only that task. The worker still stops
  when the Server refuses its credentials, its protocol version or its
  registration
  ([#643](https://github.com/durable-workflow/sdk-rust/issues/643)).
- An update that the Server queues again, because its workflow went on in the
  meantime (`update_queued_behind_wake`), is dropped until its next delivery.
  Before, the worker stopped
  ([#647](https://github.com/durable-workflow/sdk-rust/issues/647)).
- An activity that the Server refuses to start, or starts with an answer that
  the worker can't use, is logged with its task ID and the reason, and the
  worker keeps polling. The Server hands the activity out again later
  ([#881](https://github.com/durable-workflow/.github/issues/881)).
  `run_once` returns every error, as before.
- Cancelling a scope or a run is delivered at an open `select`, at a `select`
  or `parallel` that hasn't started yet, and at the next step after a `select`
  or a failed group that still has open members.
- After an update handler cancels a scope, the workflow's next `select` or
  `parallel` gets the right sequence number. Before, the run got stuck there.
- When the Server refuses a `select`, the error says which pairs of steps it
  can race.

Histories that replayed on 6.9.1 replay the same way.

## [6.9.1] - 2026-12-22

A patch release. It fixes runs that got stuck around a condition wait that was
already true when the workflow reached it. The worker process often stopped as
well. No run got a wrong result.

**Who is affected:** workflows that use `wait_condition` or
`ParallelOperation::condition`, when a condition is already true and

1. it is a member of a `parallel` group;
2. the next step opens a cancellation scope, or the wait is the last step in
   one; or
3. the next step is a timer, an activity, a child workflow or a group, and the
   run or the scope is cancelled there.

**How to recognize an affected run:** it makes no progress, and `run` or
`run_until` returns an error:

- in the first case the Server's refusal
  `development_parallel_group_unqualified`, or a replay error that names a
  condition wait;
- in the second case `recorded_command_mismatch` or
  `cancellation_scope_membership_changed`;
- in the third case the Server's refusal
  `cancellation_delivery_shape_mismatch`.

**What to do:** upgrade every worker. Runs that the Server still retries then
continue on their own. Repair the runs that it blocked. A scope can only be
cancelled within its cleanup time, which is 30 seconds unless you set it. If
that has passed, terminate the run.

### Fixed

- A `parallel` group accepts conditions that already hold. The group records
  only the members that open, and results keep their order
  ([#636](https://github.com/durable-workflow/sdk-rust/issues/636)). With an
  explicit failure policy, such a condition is still refused.
- A condition wait that already holds leaves the next step's scope and
  cancellation to that step
  ([#640](https://github.com/durable-workflow/sdk-rust/issues/640)).
- A condition with a zero timeout in a group is recorded when it is false, so
  a later signal can't change its result on replay.

Histories that replayed on 6.9.0 replay the same way.

## [6.9.0] - 2026-12-21

The client administers namespaces, matching the Go, PHP and Python clients
([.github#836](https://github.com/durable-workflow/.github/issues/836)).
Histories that 6.8.1 wrote replay unchanged.

### Added

- `Client::list_namespaces` and `Client::describe_namespace` read a
  namespace's retention, default activity start-to-close timeout, maximum
  workflow timeouts and external payload storage policy as a
  `NamespaceDescription`.
- `Client::create_namespace` takes `CreateNamespaceOptions`, which keep closed
  runs' history for 30 days unless set. `Client::update_namespace` takes a
  `NamespaceUpdate` and changes only the settings it names.
  `Client::set_namespace_external_storage` replaces the storage policy.
- `Client::delete_namespace` deletes a namespace with everything in it and
  returns a `NamespaceDeletion`: the deleted counts, and the stored payloads
  still to delete.
- `Error::is_namespace_already_exists` and `Error::is_namespace_not_found`
  name the Server's refusals. The new `Error::InvalidNamespaceOptions` means
  that a name or setting broke a limit and nothing was sent, and
  `Error::InvalidNamespaceResponse` that an answer didn't hold together.

## [6.8.1] - 2026-12-21

A Rust worker that receives a capabilities digest it cannot resolve now reads
the object that digest names from cluster info, instead of the Server's full
capabilities set
([#621](https://github.com/durable-workflow/sdk-rust/issues/621)).

### Fixed

- When a worker answer names a capabilities digest the client cannot resolve,
  the client now puts `worker_protocol.answer_capabilities` from
  `GET /api/cluster/info` in its place, the object a digest names (Native
  3.72.0 and later; [#621](https://github.com/durable-workflow/sdk-rust/issues/621)).
  It used `worker_protocol.server_capabilities`, the full set, which can also
  hold members a worker only gets by negotiating them, such as workflow task
  turns. On a Server that does not publish `answer_capabilities`, the client
  still uses `server_capabilities`. When `answer_capabilities_digest` equals
  the digest that could not be resolved, the client holds that pair, so the
  next request sends that digest instead of `none`.

## [6.8.0] - 2026-12-20

A start or child can reserve time for cleanup before its timeout, the client
can check which open runs still use a version branch, and a schedule client
creates and manages schedules
([#609](https://github.com/durable-workflow/sdk-rust/issues/609)). Histories
that 6.7.0 wrote replay unchanged.

### Added

- `WorkflowStartOptions::timeout_cleanup_seconds` reserves the last part of a
  start's execution or run timeout for cleanup written in the workflow
  ([#609](https://github.com/durable-workflow/sdk-rust/issues/609)).
  `start_workflow_with_options`, `start_workflow_with_duplicate_policy` and
  `signal_with_start` send it as the Server's `timeout_cleanup_seconds` start
  field only when it is set, and prepared signal-with-start commands carry it.
  The SDK checks Native's rules first (1 to `MAX_TIMEOUT_CLEANUP_SECONDS`, an
  execution or run timeout, and shorter than each one) and returns the new
  `Error::InvalidTimeoutCleanup` before sending. Native's
  `422 timeout_cleanup_not_supported`, sent when no live worker on the task
  queue advertises timeout cleanup, becomes the new
  `Error::TimeoutCleanupNotSupported` carrying a `TimeoutCleanupNotSupported`
  with the task queue; other 422 answers stay `Error::Http`. The PHP SDK has
  the same option and error.
- `ChildWorkflowOptions::timeout_cleanup_seconds` gives a child its own
  allowance, sent as the `start_child_workflow` command's
  `timeout_cleanup_seconds` and checked against the child's own timeouts with
  `Error::InvalidChildWorkflowOptions`.
- `Client::workflow_version_usage` reads Native's open-run version usage
  (`GET /api/workflow-version-usage`)
  ([#609](https://github.com/durable-workflow/sdk-rust/issues/609)): for one
  workflow type and change ID, the counts of open runs that recorded a version
  below a proposed minimum (`Legacy`), at or above it (`Current`) or no usable
  decision (`Unknown`, with `marker_absent`, `history_unavailable` or
  `history_invalid`), and one page of those runs in run-ID order.
  `VersionUsageOptions` takes the state filter, a page size of 1 to 200 and
  the page token. The client checks the options first
  (`Error::InvalidVersionUsageOptions`) and the `workflow_version_usage`
  capability next (`Error::WorkflowVersionUsageUnavailable`). It refuses an
  answer that doesn't match the query or whose counts, order or token don't
  hold together (`Error::InvalidVersionUsageResponse`). The Go and PHP clients
  have the same read.
- A schedule client
  ([#609](https://github.com/durable-workflow/sdk-rust/issues/609)), like the
  Go, PHP, Python and TypeScript SDKs'. `Client::create_schedule` takes
  `ScheduleOptions` (a `ScheduleSpec` of cron expressions, intervals and a
  timezone; a `ScheduleAction` with the workflow type, encoded input, task
  queue and timeouts; and the schedule ID, overlap policy, jitter, run limit,
  memo, search attributes, paused state and note) and returns a
  `ScheduleHandle`. The handle's `describe`, `update` (`ScheduleUpdate`),
  `pause`, `resume`, `trigger`, `backfill`, `history` and `delete` call
  Native's `/api/schedules` routes. `Client::schedule_handle` addresses an
  existing schedule and `Client::list_schedules` pages through them, with
  Native's status, workflow type and visibility-query filters. Schedules
  accept search attributes from Native 3.71.0. The client checks the options
  locally (`Error::InvalidScheduleOptions`) and refuses an answer it can't
  read (`Error::InvalidScheduleResponse`); `Error::is_schedule_already_exists`
  and `Error::is_schedule_not_found` recognise Native's 409 and 404.

## [6.7.0] - 2026-12-20

Starts can set the memo and search attributes, a parent can give a child
workflow an explicit workflow ID, and the client can repair a run
(sdk-rust#608, #610, #611). Histories that 6.6.0 wrote replay unchanged.

### Added

- `WorkflowStartOptions` sets the memo and search attributes of the run a
  start creates ([#608](https://github.com/durable-workflow/sdk-rust/issues/608)).
  `memo(key, value)` adds a memo entry and `search_attributes(update)` adds the
  values of a typed `SearchAttributeUpdate`; both are also public fields.
  `start_workflow_with_options`, `start_workflow_with_duplicate_policy` and
  `signal_with_start` send them as the Server's `memo` and `search_attributes`
  start fields, each only when it has an entry, so a describe or a visibility
  query sees them before the run's first workflow task. The Go, PHP, Python
  and TypeScript SDKs set the same fields. A search-attribute delete has no
  meaning at start and is refused with the new
  `SearchAttributeUpdateError::DeleteAtStart` before anything is sent. A start
  that returns an open run keeps that run's memo and search attributes.
- `Client::repair_workflow` and `Client::repair_workflow_run`, with
  `WorkflowHandle::repair` and `repair_selected_run`, call the Server's repair
  routes (`POST /api/workflows/{id}/repair` and
  `/runs/{run}/repair`) ([#611](https://github.com/durable-workflow/sdk-rust/issues/611)).
  Repair recovers a run whose next workflow task is missing, overdue or
  blocked, and returns a `WorkflowCommandResult` whose `outcome` is
  `repair_dispatched` or `repair_not_needed`. A closed run is refused with
  `run_not_active`, a selected run that is no longer current with
  `historical_run_command_rejected`, and an unknown workflow with
  `instance_not_found`, each as `Error::WorkflowCommandRejected`.
  `WorkflowCommandKind` gains `Repair`. The PHP and Python clients have the
  same call.
- `ChildWorkflowOptions::workflow_id` gives a child workflow an explicit ID
  instead of one the Server assigns
  ([#610](https://github.com/durable-workflow/sdk-rust/issues/610)), for single
  children and parallel group members. The SDK sends it as the
  `start_child_workflow` command's `workflow_id`, checked first against the
  Server's rule (1 to 128 ASCII letters, digits or `._:-`, and not `.` or `..`)
  with `Error::InvalidChildWorkflowOptions`. When the Server that delivered the
  task doesn't advertise `child_workflow_explicit_id`, the call returns the new
  `Error::ChildWorkflowExplicitIdUnavailable`, nothing is sent, and the worker
  fails the workflow task. An ID that already names a workflow is refused by
  the Server with `409 child_workflow_id_unavailable`, which rolls back the
  completion; the worker then fails that workflow task with the same reason
  and keeps running instead of stopping. Replay compares the ID with the recorded
  `ChildWorkflowScheduled.requested_child_id` and refuses a change with
  `child_workflow_id_changed`; histories without an explicit ID replay as
  before. The PHP, Python and TypeScript SDKs set the same field.

## [6.6.0] - 2026-12-19

Activities in a cancellation scope can use `abandon` on Native 3.67.0 and
later, and selections can race a child, a group of children or a condition
against a timer (sdk-rust#600). Histories that 6.5.3 wrote replay unchanged.

### Added

- An activity started from a cancellation scope's context can use
  `CancellationPolicy::Abandon` when the Server lists `abandon` in
  `cancellation_scopes.activity_cancellation_policies` (Native 3.67.0,
  Server #1808) ([#600](https://github.com/durable-workflow/sdk-rust/issues/600)).
  The scope's delivery leaves the activity running until its schedule-to-close
  timeout. Awaiting it returns its outcome when history records the outcome
  before the scope's `CancellationScopeDelivered`, and
  `Error::CancellationScopeRequested` otherwise, whether the delivery landed at
  the activity or at another call in the scope; an outcome recorded later
  doesn't change that. On an earlier Server the activity is still refused with
  `cancellation_scope_member_not_supported`, and offline replay admits it only
  when history records a scoped `Abandon` activity. Replay refuses a history
  in which a scope fenced an `Abandon` activity.
- Native 3.67.0 exports of the selection pairs Server #1808 added (a timer
  racing a child, a group of children or a condition wait, including a
  receipt-ordered condition with `SelectionCandidateReady`) and of scoped
  `Abandon` activities that finish before or after the delivery, or are still
  running when the run closes, with live tests and replay tests that refuse
  changed workflows and histories. Rust leaves the pair check to the Server,
  so the new pairs need no worker change. Replay now checks every
  `SelectionCandidateReady` against the terminal event it names, including
  when the condition won.

### Fixed

- A condition wait that lost a selection is no longer evaluated or reopened
  once the selection has its winner
  ([#600](https://github.com/durable-workflow/sdk-rust/issues/600)). The worker
  sent a repeated open for it, which Native accepts and doesn't record, so
  offline replay of a run whose timer beat a condition failed with
  `unrecorded_command`.

## [6.5.3] - 2026-12-18

Replayed queries and update validators work on runs with cancellation scopes
(sdk-rust#595). Histories that 6.5.2 wrote replay unchanged.

### Fixed

- A replayed query (`register_replayed_query`) on a run with cancellation
  scopes no longer fails with `cancellation_scope_execution_not_supported`
  (sdk-rust#595). Query replay ran the workflow with scopes turned off, so any
  run that had opened a scope failed, whatever the Server advertised. It now
  uses the capability the worker negotiated at registration, as workflow tasks
  do, and so do replayed update validators. A worker the Server did not
  confirm with `cancellation_scopes` version 1 still refuses the scope.
- `QueryContext::cancellation_scope_id()` no longer returns `None` for a scope
  history it can't read (sdk-rust#595). The signature is unchanged: the
  handler still gets `None`, but the worker then fails the task with the
  reader's `invalid_cancellation_scope_history` error, whatever the handler
  returned. A query or update validator fails with
  `query_workflow_state_unavailable`. An update handler's workflow task fails
  and is retried, so no `fail_update` is recorded.
  `request_scope_cancellation` reports the same error instead of saying the
  scope isn't one the run opened.
- Native 3.65.0 and earlier leave each event's `namespace` out of query and
  update-validation history (Server #1920), and scope history needs it. When
  that history has a scope, the worker now gives each event that lacks a
  namespace the namespace it claimed the task in, as sdk-python does.
  Workflow-task history is unchanged.

## [6.5.2] - 2026-12-18

A signal's late `workflow_sequence` no longer makes a worker refuse a history
refresh (sdk-rust#587), and a sticky worker no longer shows an update handler
a stale value (sdk-rust#589). Histories that 6.5.1 wrote replay unchanged.

### Fixed

- A cooperative tracked turn no longer fails with `retained checkpoint changed
  the verified workflow history` when a refresh after a checkpoint shows a
  retained `SignalReceived` with `workflow_sequence` (sdk-rust#587). The
  Server adds that member to a worker's copy of the event once the turn has
  applied the signal, and never changes it after that (Server #1878). The
  worker now accepts that one addition and keeps the refreshed copy, provided
  every other member is unchanged and the value matches the `SignalApplied` or
  `ConditionWaitSatisfied` that applied the signal. Any other change to a
  retained event is still refused.
- A sticky worker now reports the same `QuerySignal::workflow_sequence` to an
  update handler as a cold replay of the same history (sdk-rust#589). The
  Server adds `workflow_sequence` to a worker's `SignalReceived` once the
  signal is applied (Server #1878), but a sticky history suffix, and the
  tracked pages after a cached prefix, start after the events the worker
  caches, so a cached receipt kept its earlier form. An update that read
  `ctx.signal_events()` after a signal was applied could then return `None`
  where a cold worker returned the wait's sequence. The worker now fills in
  the cached receipt's `workflow_sequence` from the event that applies it: the
  `SignalApplied` naming the signal, or else the `ConditionWaitSatisfied`
  whose `workflow_signal_id` is the signal. A present `workflow_sequence` never
  changes, and full histories replay exactly as the Server sends them.
- When the run's message cursor advanced after a signal task but no event
  names the delivered signal (a condition wait that keeps its input order, or
  one awaiting its resolution clock's confirmation), a sticky worker now reads
  authoritative history instead of replaying a cached receipt that may be out
  of date.

## [6.5.1] - 2026-12-18

Encoding a deeply nested value no longer crashes the stack (sdk-rust#579), so
values the 6.5.0 decoder accepts can also be sent back. Histories that 6.5.0
wrote replay unchanged.

### Fixed

- Encoding a deeply nested value no longer overflows the thread's stack
  (sdk-rust#579). Since 6.5.0 the SDK decodes payloads nested up to 1,024
  levels on a 2 MiB Tokio worker thread, but encoding one, for example when a
  worker returned a value it had received, recursed through Apache Avro once
  per level and could abort the process. The encoder now measures a value's
  nesting without recursing and encodes a value nested more than a few levels
  deep on a thread with a stack sized for it, as the decoder does. Typed
  values convert to an Avro Value without recursing, and the Avro JSON reader
  walks a Server answer without recursing. A value nested up to 1,024 levels
  now encodes on a 2 MiB thread, and a deeper one, which no SDK decodes, is
  refused with `invalid_payload_framing`, the decoder's error, instead of
  crashing. Every other value encodes to the same bytes as before.

## [6.5.0] - 2026-12-18

Hardens binary Avro decoding against payloads that expand into millions of
allocations or crash the stack (sdk-rust#573), with limits shared by every
Durable Workflow SDK. Legitimate payloads and histories that 6.4.0 wrote
decode unchanged.

### Security

- Binary Avro payloads are decoded within a value-count and a nesting limit,
  the same in every Durable Workflow SDK (sdk-rust#573). Before, a small
  payload could declare an array or map block large enough to make Apache
  Avro reserve gigabytes, and a deeply nested one could overflow a worker
  thread's stack and abort the process. Before Apache Avro reads a payload,
  the SDK now walks it without building anything and refuses:
  - more than 1,048,576 values, counting the top-level value, every array
    item, every map value and every map key, with `avro_value_limit_exceeded`;
  - an array or map block that declares more items than there are bytes left,
    with `avro_block_count_exceeds_input`, before anything is allocated;
  - arrays and maps nested more than 1,024 deep, with
    `invalid_payload_framing`.

  Payloads nested more than a few levels deep are decoded on a thread with a
  stack sized for them, so the deepest allowed payload decodes on a 2 MiB
  Tokio worker thread. `set_avro_decode_limits` sets other limits for the
  process: the value limit either way, and the depth limit only lower, for
  example to 64. `decode_avro_value_with_limits` and
  `decode_payload_with_limits` take limits for one call. See the README
  section *Avro decode limits*.
- The decoder now also refuses, as `invalid_payload_framing`, malformed input
  that Apache Avro read loosely and no SDK encoder writes: an array or map
  block whose declared byte size doesn't match its items, and a varint wider
  than 64 bits. The Go and Python SDKs refuse the same frames.

## [6.4.0] - 2026-12-17

Signal and condition waits can join a cancellation scope on Native Server
3.63.0 and later (sdk-rust#572), and workflow stream emits refuse cleanly on a
Server that would drop them (sdk-rust#570). Histories that 6.3.0 wrote replay
unchanged.

### Added

- `wait_signal`, `wait_condition` and `next_signal` called from a scope's
  context join the scope when the Server's `cancellation_scopes.member_kinds`
  lists `signal_wait` and `condition_wait` (Native 3.63.0, Server #1808). The
  opening command carries `cancellation_scope_id`, and a condition wait's
  timeout timer joins the scope too. On an earlier Server the waits are still
  refused with `cancellation_scope_member_not_supported`.
- The scope's cancellation closes each open wait with `SignalWaitCancelled` or
  `ConditionWaitCancelled` and cancels its timeout in the same step. The wait
  the workflow awaits returns `Error::CancellationScopeRequested`, and so does
  any other cancelled wait of the scope that is awaited later. A wait that
  already had its result keeps it.
- A signal received for a scoped wait just before the cancellation stays that
  wait's outcome. The Server applies it to the wait on a later workflow task
  (Server #1882), and the worker does not hand it to another wait. A signal
  that arrives after the cancellation stays buffered for the run, so
  `next_signal` returns it.
- Scope delivery at a selection handle: when a scoped selection has resolved
  and workflow code awaits another member's handle after the scope is
  cancelled, the worker delivers there (`call_kind: selection_handle`) when the
  Server's `delivery_call_kinds` lists it. A block without the field delivers
  at every call kind but a selection handle.
- Scoped `parallel` groups can hold signal waits.
- The worker checks each delivery's `wait_cancellations` receipts against the
  refreshed history. Replay recomputes each preparation's `wait_members` and
  their descriptor hashes, and refuses a wait whose scope, timeout or
  cancellation changed.
- Replay of a history that records no scoped wait where workflow code opens
  one returns the refusal that run got, so runs that started on an earlier
  Server keep replaying after the Server is upgraded.

### Fixed

- A workflow task whose commands append to, close or error a workflow stream
  fails with `workflow_stream_directives_unavailable` (type
  `RuntimeCapabilityUnsupported`) when the Server's cluster info doesn't
  advertise `workflow_stream_directives`. Native before 3.62.0 recorded the
  `record_side_effect` and dropped its `workflow_stream` directive, so those
  items, closes and errors were lost (durable-workflow/server#1870). The
  client returns `Error::WorkflowStreamDirectivesUnavailable` and sends
  nothing, and the retried task completes after an upgrade (sdk-rust#571).
- A scope's frozen descriptor hashes keep a group frame's
  `parallel_group_policy`, as Native's do. A scoped member of a group with an
  explicit failure policy no longer fails replay of its preparation.

## [6.3.0] - 2026-12-16

Update handlers can cancel a cancellation scope (sdk-rust#551). This works on
Native 3.58.0 and later, the same Servers that run scopes. Histories that
6.2.0 wrote replay unchanged.

### Added

- Update handlers can cancel a cancellation scope (sdk-rust#551).
  `QueryContext::cancellation_scope_id` names the scope of the operation the
  run is waiting on. `QueryContext::request_scope_cancellation` and
  `request_scope_cancellation_with_cleanup_timeout` send
  `request_scope_cancellation` in the same completion as the update's
  `complete_update`, and the Server delivers it on a later workflow task. A
  failed update sends no request, and query handlers stay read-only.
- Workflow replay leaves a scope request that an update made out of workflow
  code's recorded commands. It identifies the request by the update's workflow
  task in history.

## [6.2.0] - 2026-12-15

Query and update-validator replay stops at the first side effect past the
processed history (sdk-rust#553). It adds `Error::ObservationFrontier`.
Histories that 6.1.0 wrote replay unchanged.

### Fixed

- A replayed query or update validator no longer runs a `side_effect` callback
  past the processed history (sdk-rust#553). A committed snapshot can end at a
  `TimerFired` that no workflow task has processed yet. Replay for the
  observation used to run on into the next side effect and call its callback,
  so the query answered with a freshly computed value. Replay now stops at the
  first side effect with no recorded result, as it does at a new timer or
  activity, and reads the state there. The Go SDK (since sdk-go#340) and the
  Python SDK do the same. The stopped call returns the new
  `Error::ObservationFrontier`. A body that swallows it and completes is
  refused with `query_workflow_state_unavailable`. Workflow-task replay still
  records the side effect.

## [6.1.0] - 2026-12-15

Cancellation scopes (sdk-rust#546). A cooperative worker runs them where a
Native Server advertises `server_capabilities.cancellation_scopes` version 1
(durable-workflow/server#1800). Native 3.58.0 is the first published release
that does. Histories that 6.0.0 wrote replay unchanged.

### Added

- `WorkflowContext::open_cancellation_scope` returns a `CancellationScope`.
  Activities, timers and child workflows started from
  `CancellationScope::context()` join the scope, and scopes nest.
  `CancellationScope::cancel` and `cancel_with_cleanup_timeout` author the
  `request_scope_cancellation` command. The Server fences the scope's
  activities and timers and asks its child workflows to cancel under their
  `cancellation_policy`. The scope call the workflow is awaiting then returns
  `Error::CancellationScopeRequested`, and the rest of the workflow keeps
  running. Replay matches the request to its `ScopeCancellationRequested`
  step, and raises the cancellation only at the recorded delivery.
- `WorkflowContext::current_cancellation_scope` returns the handle inside
  `WorkflowContext::cancellation_scope`.
- `WorkflowContext::start` authors a call's command without waiting for its
  result, so workflow code can start several scope members before awaiting
  one. Awaiting a started call is a cancellation boundary.
- Scoped child workflows carry `cancellation_scope_id`. A
  `WaitCancellationCompleted` child holds the delivery until it closes: the
  worker completes the turn and delivers again on the task the child's close
  creates.
- `Error::CancellationScopeMemberRefused`
  (`cancellation_scope_member_not_supported`) refuses a signal or condition
  wait, a local activity, or an `Abandon` activity in a scope before anything
  is sent.
- `WorkflowEnvironment::cancellation_scopes_supported(false)` replays as on a
  Server without scopes. A cooperative worker otherwise replays scope
  histories as on Native.

### Changed

- Scope authoring and delivery follow the advertised capability instead of
  the hidden `candidate_cancellation_scope_authoring` and
  `candidate_cancellation_scope_delivery` builder methods. The methods still
  compile and keep their earlier effect. Without the capability, opening a
  scope returns `cancellation_scope_execution_not_supported`, whose message now
  names the capability it needs. A scope request and a scoped child workflow
  always need the capability.
- On a Server that advertises scopes, update-only workflow tasks run on runs
  with scope history. They never deliver a scope's cancellation.
- A scope that already holds a request under another root, from workflow
  code or a run cancellation, keeps it when an outer scope's or the run's
  cancellation reaches it. A call in the scope delivers the outermost pending
  request, as Native prepares it, and replay accepts the
  `CancellationScopeRequestConflicted` that Native records. It no longer
  fails with `pending scope selection changes its original ancestor lineage`.
- Commands authored earlier in the same workflow task as a scope opening or a
  scope delivery are committed through Native's `checkpoint` route first. A
  side effect, marker, memo, activity, timer or child before an opening no
  longer completes the task without the opening. Waits, local activities and
  other completion-only commands still end the task before the opening.
- `WorkflowEnvironment::replay` reads a scope history imported with
  `WorkflowHistory::from_export`. A history export bundle describes one run
  and omits the per-event namespace that the Worker API sends.

## [6.0.0] - 2026-12-14

Rust SDK 6.0.0 batches the breaking changes planned in #505 so that 6.x
minors can grow without another major release. It changes the shape of some
public types. It does not change how workflows replay, which payloads the SDK
writes, or what it sends to the Server. A 6.0.0 worker replays histories that
5.x wrote, and 5.x replays 6.0.0's, so both can run in the same fleet.
`docs/migrate-5-to-6.md` walks through each change.

### Breaking

- **Rust 1.89.** The minimum supported Rust is 1.89, and the `msrv-1-86`
  feature is removed. The SDK no longer pins `uuid`, `icu_*`, `yoke-derive`
  or `bon` to exact versions, so an application resolves them freely,
  including alongside the native Server library's newer Avro crate.
- **Boxed `Error` payloads.** `Error` shrinks from 440 to 120 bytes, so
  applications that return the SDK's `Result` can keep Clippy's
  `result_large_err` lint on. These variants hold a `Box` of the same type as
  before:
  - `ActivityFailed`, `ActivityTaskRejected`, `CancellationScopeRequested`,
    `ChildWorkflowFailed` and `CooperativeCancellationRequested`;
  - `PayloadTypeMismatch`, `Protocol`, `QueryFailed` and `UpdateStillPending`;
  - `WorkflowCancelled`, `WorkflowCommandRejected`, `WorkflowFailed`,
    `WorkflowTerminated` and `WorkflowTimedOut`;
  - `WorkflowTaskCompletionTooLarge` and `WorkflowTaskHistoryLimitExceeded`.

  `UnrecognizedUpdateOutcome::receipt` is a `Box<serde_json::Value>`.
  Matching a variant and reading through its binding compiles unchanged. Code
  that builds one of these variants wraps the payload in `Box::new`, and code
  that moves the payload out writes `*payload`.
- **`TransportError`.** `Error::Transport` holds a new
  `durable_workflow::TransportError` instead of `reqwest::Error`, so the HTTP
  client is no longer part of the API.
  - It keeps `is_timeout()`, `is_connect()`, `is_request()`, `is_body()` and
    `is_decode()`.
  - It adds `status()` and `url()`.
  - Its `source()` is the HTTP client's error.

  `From<reqwest::Error> for Error` is removed.
- **`#[non_exhaustive]`.** 91 public types are `#[non_exhaustive]`, so a 6.x
  minor can add a field or a variant:
  - the kinds, outcomes and modes the Server extends;
  - the tasks, results and failures the SDK returns;
  - the option types.

  Outside the crate, a `match` on one of these enums needs a wildcard arm. A
  struct pattern needs `..`. An option is built with `new()` or `Default` and
  its builder methods, or by assigning its fields. `AvroValue`,
  `ConditionWaitResult`, `SelectionKey`, `ParallelSettledResult` and the input
  types applications build stay exhaustive.

### Added

- **Builders.** `WorkflowResultOptions`, `WorkerRetryPolicy`,
  `ChildWorkflowRetryPolicy`, `NexusServiceOptions` and
  `CooperativeCancellationOptions` have `new()` and a builder method per
  field, like the other option types.
- **Test-double constructors.** `WorkflowTask::new`, `ActivityTask::new`,
  `QueryTask::new`, `ActivityFailure::new` and `CancellationRequest::new`
  build the types an application stubs in its own tests.

## [5.16.0] - 2026-12-14

Avro JSON keeps map order (durable-workflow/server#1794). A worker lists the
version 2 response flags where a Native Server (3.57.0 and later) advertises
them, and reads every Avro JSON answer back to the stored bytes.

### Added

- An opted-in worker lists `avro_json_workflow_task_responses_v2`, and
  `avro_json_activity_arguments_v2` with provisional activity delivery, where
  the Server advertises each with `version: 2`. Where only version 1 is
  advertised (Native up to 3.56.0), it lists `_v1` as before: this SDK's maps
  are sorted, so that Server's sorted Avro JSON input stores the same bytes.
  Each projection is listed once, and either confirmed version grants it.
- The SDK's copy of the Server's v2 Avro JSON Value vectors
  (`tests/fixtures/avro-json/avro-json-value-v2.json`, server
  `e40083a2`), checked both ways next to the v1 copy.

### Fixed

- An Avro JSON payload in a Server answer is turned back into binary with
  each map's entries in the order the Server sent them, at every depth,
  instead of in UTF-8 key order. A map another SDK stored unsorted (a binary
  PHP or Python worker, or an Avro JSON signal on Native 3.57.0) now
  reads back to its stored bytes, as a binary worker receives them. Decoded
  values were already the same, because Rust maps are `BTreeMap`s.

## [5.15.0] - 2026-12-13

Clients and workers can opt in to Avro JSON payloads where a Native Server
(3.56.0 and later) turns them on. Binary Avro stays the default and the
fallback, and nothing changes for a client that doesn't opt in.

### Added

- Optional Avro JSON payloads (durable-workflow/server#1598), to the shared
  design the Go, PHP and Python SDKs follow. `ClientBuilder::avro_json(true)`
  opts a client in; it is off by default and shown in the redacted `Debug`.
  A `Worker` uses its client's setting. Binary Avro stays the default and the
  fallback. See the README section *Avro JSON payloads* and
  `docs/avro-json-payloads.md`.
- An opted-in client sends keyed signals, selected-run signals,
  signal-with-start's `signal_input`, keyed updates, message-stream appends,
  activity results and failure details, workflow-task commands,
  cancellation-scope checkpoints, continuation completions and query-task
  results as `{"codec":"avro-json","value":…}`, each only where
  `GET /api/cluster/info` advertises the route's switch. Discovery is re-read
  at most once a minute. Start input, query arguments, schedules, external
  payload references and raw requests are unchanged.
- A `422 unsupported_payload_codec` refusal, in either of Native's two shapes,
  is resent once in binary under the same key or lease, and that route stays
  binary until the next discovery read.
- An opted-in worker lists `avro_json_workflow_task_responses_v1`, and
  `avro_json_activity_arguments_v1` with provisional activity delivery, where
  the Server advertises them, and keeps the registration token only when the
  reply confirms the flag. Every Avro JSON payload in an answer is turned into
  the canonical binary envelope before the SDK reads it, so history, replay
  and the sticky cache see the bytes a binary worker would.
- Payload protection turns the option off. Strict JSON-only workers are not
  exposed.

### Fixed

- Each worker task lane boxes its poll, as `run_once` already did, so a
  debug-build worker's poll and settlement state stays off the lane's stack.
  The deepest storage-admission worker test needed just under the 2 MiB
  default thread stack before this change and needs under 1.5 MiB after it.

## [5.14.0] - 2026-12-13

Workers read recorded SDK behavior flags, and a Nexus call no longer loops on
a Server that doesn't run service operations. Native release builds don't
author flags yet (durable-workflow/server#1784), so nothing changes until a
Server records one. Upgrade every Rust workflow worker that declares
supported patch IDs to 5.14.0 before flag authoring is turned on.

### Added

- The worker reads SDK behavior flags (sdk-rust#520), to the shared spec the
  Go, PHP and Python SDKs follow. A worker that declares supported patch IDs
  offers `sdk_behavior_flags_reader` at registration when the Server
  advertises it, as Native Server 3.46.0 and later do. If the Server accepts
  the turn profile without acknowledging the reader, registration fails with
  `sdk_behavior_flags_reader_registration_mismatch`.
- Before any workflow code runs, each claimed turn validates its
  `SdkBehaviorFlagsActivated` events. The flags in effect at the turn must
  match the claim's `effective_sdk_behavior_flags`; a mismatch is invalid
  history.
- No production flag exists yet. A claim that carries a flag the worker
  doesn't know is released to
  `/worker/workflow-tasks/{id}/fail` with an `sdk_behavior_flag_incompatibility`
  body and no failure, and the worker checks for a `released` receipt with
  reason `unsupported_sdk_behavior_flag`. An unconfirmed release is a worker
  error, never a task failure.
- Queries and update validations on such a run are refused with reason
  `unsupported_sdk_behavior_flag`.
- Offline replay through `WorkflowHistory::from_tracked_export` returns the new
  `Error::UnsupportedSdkBehaviorFlag`, naming the flag and the first turn it
  affects. A prefix that ends at the turn that recorded the flag replays. The
  untracked entry points refuse histories that contain an activation.
- An activation is not a command step, so it never shifts a replayed command's
  position.

### Fixed

- A Nexus call (`WorkflowContext::call_nexus_service` and
  `call_nexus_service_with_options`) no longer loops against a Server that
  doesn't run it (sdk-rust#522). The Worker reads `start_service_operation`
  from each workflow poll's `server_capabilities.supported_workflow_task_commands`,
  the same signal the PHP and Python SDKs read. Cluster-info
  `capabilities.nexus` doesn't count. When the command is missing, a call with
  nothing recorded returns the new `Error::ServiceOperationsUnavailable` and
  sends nothing; the call takes no command sequence. If the workflow returns
  it, the run fails once, non-retryable, with exception type
  `ServiceOperationsUnavailable` and the PHP and Python message
  `service_operations_unavailable: the connected runtime did not advertise
  start_service_operation support.` Before, Native Server, which doesn't run
  service operations yet, refused each completion with 422
  `unsupported_workflow_command` and the workflow task was retried forever
  (server#1746). Recorded calls, including a pending recorded call, replay as
  before.
- `WorkflowEnvironment::service_operations_supported(false)` replays a history
  recorded against such a Server, so a refused call takes the same path
  offline. Offline replay still treats Nexus calls as runnable by default.

[6.0.0]: https://github.com/durable-workflow/sdk-rust/compare/5.16.0...6.0.0
[5.16.0]: https://github.com/durable-workflow/sdk-rust/compare/5.15.0...5.16.0
[5.15.0]: https://github.com/durable-workflow/sdk-rust/compare/5.14.0...5.15.0
[5.14.0]: https://github.com/durable-workflow/sdk-rust/compare/5.13.0...5.14.0

## [5.13.0] - 2026-12-12

Portable activity failure causes need Native Server 3.54.0 or later with
`DW_ACTIVITY_FAILURE_CAUSES_ENABLED` on. Roll out readers, then the setting,
then producers: upgrade every workflow worker on the queue to 5.13.0, which
registers as a reader, then turn the setting on. A 5.13.0 activity worker
sends causes only while the Server advertises the descriptor, so it starts
once the setting is on. Against an older Server, or with the setting off, no
list is sent and behavior is unchanged.

### Added

- Portable activity failure causes (durable-workflow/server#1477).
  `FailureCause` puts an application-authored `{type, message}` cause in an
  activity error's source chain. When the Server advertises
  `activity_failure_cause_chain` version 1, remote activity failure reports
  carry `failure.causes`: the consecutive `FailureCause` links below the
  reported layer, immediate cause first, stopped at the first other link, at
  the advertised count, at the first blank, U+0000 or over-long type or
  message, and before the advertised encoded size would be exceeded. Strings
  are never trimmed or truncated. Causes never change the reported type,
  details, `non_retryable` flag or retry. A 409
  `activity_failure_causes_reader_unavailable` or 422
  `invalid_activity_failure_causes` refusal is logged and the same failure is
  sent again without the list. Local activities do not send causes.
- Workflow workers register `activity_failure_cause_chain_reader` and expose
  live causes through the existing `ActivityFailure::causes()`. A 409
  `activity_failure_causes_reader_required` history page fails that workflow
  task instead of retrying the page.
- `Client::export_portable_workflow_history` requests the
  `durable-workflow.portable.history-export` revision-1 envelope and verifies
  its four members, revision and integrity before returning it.

[5.13.0]: https://github.com/durable-workflow/sdk-rust/compare/5.12.1...5.13.0

## [5.12.1] - 2026-12-11

### Changed

- The `hello_world` example and the README read the environment variable names
  that every Durable Workflow SDK uses (durable-workflow/.github#621):
  `DURABLE_WORKFLOW_SERVER_URL`, `DURABLE_WORKFLOW_NAMESPACE`,
  `DURABLE_WORKFLOW_TASK_QUEUE`, `DURABLE_WORKFLOW_AUTH_TOKEN`,
  `DURABLE_WORKFLOW_CLIENT_TOKEN` and `DURABLE_WORKFLOW_WORKER_TOKEN`. The
  previous names remain accepted aliases. In the example,
  `DURABLE_WORKFLOW_SERVER_URL` now wins over `DURABLE_WORKFLOW_RUNTIME_URL`
  when both are set. The SDK library itself reads no environment variables, so
  its behavior is unchanged.

### Fixed

- `Worker::run_until` returns promptly after its shutdown future resolves
  when the worker is idle. An in-flight long poll that has not started to
  receive a response is abandoned when shutdown begins, instead of being
  waited out for up to the 25-second drain window. A poll whose response has
  started is read, and any task in it is handled and settled under the
  existing drain rules. If the Server leased a task to a poll response that
  was abandoned in flight, the worker's deregistration recovers the lease:
  Native redelivers the workflow task at once and settles an activity attempt
  as lost (`worker_deregistered`), to be retried under its retry policy; a
  lease that is not recovered that way expires. `run_once` and direct
  `Client` polls are unchanged. (#505)

[5.12.1]: https://github.com/durable-workflow/sdk-rust/compare/5.12.0...5.12.1

## 5.12.0

### Changed

- A local activity that sets no start-to-close, schedule-to-close or heartbeat
  timeout now gets a start-to-close timeout of
  `DEFAULT_LOCAL_ACTIVITY_START_TO_CLOSE_TIMEOUT` (3,600 seconds), matching
  Native's default for a remote activity, so every new activity has a finite
  deadline (durable-workflow/.github#528). Any explicit timeout replaces the
  default. Histories recorded before this change, whose local activities have
  no timeouts, replay unchanged. `WorkflowEnvironment` accepts the default
  bound offline because it is never reached there. (#495)

### Fixed

- A workflow with a worker-session activity replays from a history that
  records no worker-session routing. Native Server 3.50.1 and earlier left the
  routing out of the activity snapshot, so cold replay refused every such run
  at its next workflow task with `activity_worker_session_mismatch`, and the
  run stopped. A recorded session, or an explicit null, must still match the
  authored call. Native records the routing again from durable-workflow/server#1655. (#496)

## 5.11.1

### Fixed

- An admitted provisional activity delivery with a heartbeat timeout no longer
  drops its claim before the callback starts. Admission starts a fresh
  heartbeat interval, and the worker had measured it from the earlier poll's
  `server_time`, so any admission latency made the interval look longer than
  the recorded `heartbeat_timeout`. The worker now measures it from a Server
  time no earlier than admission. Rust 5.11.0 workers are the first to receive
  provisional deliveries from Native Server 3.50.0, because they send their
  registration token; activities with a heartbeat timeout never ran there.

## 5.11.0

### Security

- Workers send their registration token with lease requests, continuation
  history, the fleet heartbeat and worker-session requests when the Server
  advertises `lease_registration_token`. Native Server 3.50.0 requires the
  token from every worker by default, so upgrade workers before the Server.
  Against an older Server the worker sends no token and behaves as before.
- A worker that holds a registration token deregisters through the fenced
  route and keeps the token until the Server confirms.

## 5.10.0

### Added

- `WorkflowHistory` reads revision 1 portable history envelopes for tracked and
  untracked offline replay. It verifies the checksum and any required HMAC
  before reconstructing the workflow. Use `from_portable_export_json` to
  reject duplicate object keys and invalid Unicode in the original JSON. (#483)
- `ActivityFailure::causes` exposes the ordered application causes recorded with
  a remote activity failure. The existing top-level fields still describe the
  terminal failure and its retryability. (#483)

## 5.9.1

### Fixed

- Offline replay rejects unsupported or malformed declared history export
  revisions before invoking workflow code. Existing unversioned histories
  remain supported. (#477)

### Documentation

- The package and API reference describe self-hosted Durable Workflow Server.
  (#478, #479, #480)

## 5.9.0

### Added

- Rust workers that negotiate Native workflow turns now advertise support for
  grouped workflow turn inputs. Native Server can use the registration to
  route recorded grouped outcomes to a compatible worker. (#474)

## 5.8.0

### Added

- Rust workers can declare staged workflow patches with `Worker::supported_patch_ids`.
  On a Native queue with workflow-turn enrollment, the worker negotiates
  protocol 1.24 and replays the recorded patch decision at its logical turn.
  Compatible workers can resume marked work after a restart. (#465, #469)
- Revision 3 offline replay uses the recorded workflow turns and applied inputs.
  Managed queries and update validators use the same committed history
  boundaries as workflow replay. (#469)

## 5.7.0

### Added

- Native workers can negotiate provisional remote activity delivery with
  Native Server 3.39.0. When shutdown begins before admission, the worker can
  release the delivery so a replacement continues the same activity on its
  original application attempt. The SDK uses the ordinary delivery protocol
  when the Server advertises the earlier capability set. (#453)

- Rust clients can read snapshot-bound workflow task history on negotiated
  protocol 1.24 claims. The reader checks that every page belongs to the same
  task attempt and history cut. Clients can also request an explicit portable
  history export revision. (#467, #468)

## 5.6.0

### Added

- `Worker::run_until_with_registration` invokes a startup callback with the
  accepted Server registration receipt before the worker starts polling.

- `WorkflowContext::updates_as` binds committed update arguments to Rust
  types. `WorkflowContext::start_child_workflow_typed` binds a child workflow's
  result. An incompatible recorded binding faults the parent workflow task
  with the history sequence so a compatible worker can resume the same run.

### Qualification

- The five committed-payload recovery cases passed the shared corpus and
  source-level worker tests. The published Native check for repeated fenced
  failures and same-run recovery is tracked in [#440][rust-440] and awaits a
  Native release containing [Server #1501][server-1501].

[rust-440]: https://github.com/durable-workflow/sdk-rust/issues/440
[server-1501]: https://github.com/durable-workflow/server/pull/1501

## 5.5.2

### Fixed

- During graceful shutdown, workers retry transient activity outcome reports
  within the remaining activity lease and drain period. The retry sends the
  original completion or failure on the original attempt. Explicit storage
  admission waits still stop when shutdown begins. (#445)

## 5.5.1

### Fixed

- On graceful worker shutdown, admitted remote activities retain their
  existing lease and can record their original outcome before deregistration.
  The worker stops polling and sending worker heartbeats as it starts the
  25-second drain. Admitted activities can still renew their leases. (#441)

## 5.5.0

### Added

- `WorkflowContext::wait_signal_as` and `signals_as` bind positional signal
  arguments to Rust types. When workflow code reads incompatible recorded
  arguments, the worker faults the task with the signal's history sequence
  so a compatible worker can resume. Replay reuses the recorded result of a
  satisfied condition wait. Call `signals_as` after the wait to check the
  arguments on replay. (#434)

### Fixed

- If a worker cannot decode a committed signal payload, it faults the workflow
  task with `payload_type_mismatch` and the recorded history sequence. A
  compatible worker can resume the run. (#431)

## 5.4.0

### Added

- `Error::update_execution_failure()` reads the failure receipt for an accepted
  workflow update. Avro update handlers can return `Error::UpdateArgumentDecode`
  when they cannot bind caller arguments. (#428)

### Fixed

- Undecodable arguments for a newly claimed workflow update fail that update
  with fixed text. If a worker cannot decode committed update history, it
  reports `payload_type_mismatch` and the recorded event sequence so another
  worker can resume the run. Update handlers run only for newly claimed
  updates. (#428)

- On protected runs, Native versions that redact update failure types report
  a generic protected update failure for unreadable caller arguments. The
  typed receipt still identifies the failed update. Server tracks retaining
  the fixed `update_argument_decode_failed` code.
  [Server #1508](https://github.com/durable-workflow/server/issues/1508)

## 5.3.0

### Added

- Activity handlers can wrap a classified `ActivityError` with a Rust cause
  using `ActivityError::with_source` or `Error::activity_handler`. They can
  attach Avro details with `ActivityError::with_details`, returning the new
  `ActivityErrorWithContext`. The innermost classified error supplies the
  portable type, message and details. A stop flag on any classified layer
  prevents retries. Remote activities send details within the failure-report
  size limits. Local activities include details when the Server advertises
  version 1 of the local failure-details field and the value fits
  `min(max_envelope_bytes, 64 KiB)`, 64 levels of depth, and 16,384 logical
  Values. Doubles must be finite. When the local value exceeds those limits,
  the worker omits details and still reports the type, message and stop flag.
  Workers with payload protection omit details. `Error` gains the
  `ActivityErrorWithContext` and `ActivityHandler` variants. (#410)

## 5.2.1

### Fixed

- Worker authentication diagnostics name the runtime origin, namespace and
  HTTP status. When a worker stops on HTTP 401 or 403, the diagnostic also names
  the credential settings to check. The HTTP response body stays out of these
  logs and remains available on any returned error. (#422)

## 5.2.0

### Security

- With payload protection enabled, a worker no longer sends decoder, serde or
  encoder diagnostics to the Server, since they can quote a decrypted value
  (for example `Unknown variant ServerError-...`). Earlier releases sent that
  text in plain text in the `message` and `exception.message` of a
  `fail_workflow` command for an uncaught error (including nested cause and
  saga compensation messages), in other workflow-task failure messages such as
  a `workflow_entry_arguments_mismatch` refusal, and in an activity task
  failure (an input that fails to decode, a result that fails to encode, or an
  error a handler propagates). This release also covers the `stack_trace` of
  the new `payload_type_mismatch` fault. The diagnostic is replaced with fixed
  text. An application's own `ActivityError` message is sent as written. Every
  `Error::Codec` text is withheld, including SDK checks that quote no value,
  because decoder output arrives in the same variant. The operation, handler or
  activity name, the Rust type name and the history sequence are kept. This
  matches how protected query and update failures are reported. Workers
  without payload protection send the same text as before. If protected
  values may have reached Server failure records or logs this way, review who
  can read them. (#411, #419)

### Added

- `Worker::register_typed_activity_args` reads the complete positional activity
  argument list into a tuple or vector. Wrap a single list argument in a
  one-element tuple when calling an activity from Rust. Existing
  registrations and outbound activity commands are unchanged. (#386)
- `Worker::namespace`, `Worker::task_queue`, `Worker::workflow_types` and
  `Worker::activity_types` return the worker's namespace, task queue, and
  sorted registered workflow and activity type names. (#390)
- `Client::start_workflow_with_duplicate_policy` selects how to handle an
  existing workflow ID with an `OpenRunPolicy` and returns a
  `WorkflowStartReceipt` with the exact run and its `WorkflowStartOutcome`.
  (#407)

### Behavior changes

- A recorded activity result that cannot bind to the Rust type the workflow
  declared for it now fails the workflow task, even when workflow code catches
  the binding error. Earlier releases returned the error to workflow code, and
  a workflow that caught it went on to complete the run with the bad binding.
  A worker running fixed code could not then recover that run. (#411)

  This applies to `activity_typed`, `activity_typed_with_options` and
  `ActivityCall::typed`. Workflow code still receives
  `Error::ResultDecoding`. Whatever it does next, the worker sends no
  completion or commands for that task. It reports the fenced workflow-task
  failure with `reason` `payload_type_mismatch` and an integer `sequence` when
  history records one, the history sequence of the `ActivityCompleted` event.
  Its `message` is fixed SDK text. The activity name, declared type and decoder
  diagnostic go in `stack_trace`, because Servers scan the `type` and
  `message` for repair-marker phrases (a type named `PaymentServerError`
  matches `servererror`) and stop redelivering a matching task. The run stays
  open. A worker whose declared type accepts the recorded value then processes
  the redelivered task and completes the same run without running the activity
  again. Before this change, an uncaught binding error failed the run; it now
  fails only the task.

  To accept optional or variant results, declare a type that accepts them, such
  as an `Option`, an enum or `AvroValue`. Argument encoding errors and local
  activity results are unchanged.

  The task failure is `Error::PayloadTypeMismatch`, with the new public
  `PayloadTypeMismatch` details and the `PAYLOAD_TYPE_MISMATCH` reason
  constant. Replays through the `testing` module return that error for such a
  task.

### Changed

- Workflow starts omit the run and execution timeouts unless configured.
  Server can apply namespace limits, and an omitted timeout is unbounded
  without a limit. To retain the previous defaults, set
  `WorkflowStartOptions::new().run_timeout_seconds(600).execution_timeout_seconds(3600)`.
  This also applies to signal-with-start. Send or discard prepared
  signal-with-start records with either timeout omitted before rolling back to
  5.1.0 or earlier. Those versions reject the record during restore. (#404)
- A typed activity, child workflow, signal or update call whose arguments
  cannot be encoded now returns `Error::ArgumentEncoding`, which names the
  calling operation and keeps the codec cause. Earlier releases returned
  `Error::HandlerType`, which read as if the remote handler had rejected its
  input. A typed result that cannot be converted at the call site returns
  `Error::ResultDecoding` with the requested Rust type. `Error::HandlerType`
  now covers only a handler that cannot decode its input or encode its result.
  An activity that fails either way still reports a non-retryable
  `ActivityCodecError`. (#391)

### Fixed

- Typed Rust maps accept an empty Avro list, including in nested fields supplied
  by a PHP caller. A non-empty list still fails for a map target, and a Rust
  map is still sent as an Avro map. (#387)

## 5.1.0

### Added

- Workers register `condition_wait_resolution_clock`
  (durable-workflow/.github#525, server#1424). On a lease that allows it, a new
  root condition wait outside a cancellation scope opens with
  `condition_wait_resolution_clock_policy: "task_start_v1"`, and a reopen keeps
  the policy recorded for its occurrence. The first task that runs past such a
  satisfied wait confirms it with `condition_wait_resolution_clock_wait_id`,
  even with no new command. That holds whatever resumed the run. A wait whose
  continuation already committed in an earlier task is never confirmed late.
  A `condition_wait_resolution_clock_*` refusal of a completion abandons only
  that claim; the worker keeps polling.
  `replay_now()` after the wait then reads the instant the Server fixed for that
  task. It reads the same instant on replay, from `ConditionWaitSatisfied`. A
  satisfaction recorded without the clock keeps the previous value, as before.
  A recorded clock that is invalid, or that fails Workflow Core's cross-checks
  (another wait, a duplicate opening, an instant before the opening, an
  unmarked ordered wait), makes the clock unavailable. A receipt-ordered wait
  reads the candidate bound to its explicit positive resolution.

### Fixed

- `serde_json` numbers retain their Avro long or double representation when
  `arbitrary_precision` is enabled, including in Laravel integrations. Payloads
  already stored as maps containing `$serde_json::private::Number` stay in that
  form in history and in other SDKs that read them. (#389)

## 5.0.0

### Breaking changes

- Public timestamp APIs now use `jiff::Timestamp`. Import it from
  `durable_workflow::jiff`. This affects the workflow and query replay
  clocks, activity heartbeat timestamps, and cancellation deadlines.
  See the [Rust SDK 5 migration guide](docs/migrate-4-to-5.md). (#283)

## 4.33.1

### Fixed

- A `wait_condition` that is satisfied when first evaluated records no
  command. Replay now accepts that. Earlier releases replayed such a wait
  against the next recorded command and failed the workflow task, with
  `condition_wait_occurrence_mismatch` when the next command was a later
  condition wait, or with a command mismatch when it was an activity, timer,
  side effect or other command. Because every workflow task replays from the
  start, an affected run failed on its next task, not only after a worker
  restart. This affected the documented pattern of `wait_condition!` over
  `ctx.signals(..)` when the signal arrived first. (#369)
- If history records no wait for a condition but its predicate is false on
  replay, the task fails with `condition_wait_unrecorded_but_unsatisfied`.
  Opening a wait at that point would contradict the recorded history.

### Upgrade note

- Runs that earlier releases could not replay for this reason continue once
  their workers run this release. No history change or reset is needed. This
  was checked by recording a run with 4.33.0, confirming that a 4.33.0 worker
  fails it, and completing it with this release. Only those failing paths
  changed, so every history that replayed before replays the same way.

## 4.33.0

### Added

- `WorkflowContext::next_signal(name)` returns the earliest signal with that
  name that no earlier `next_signal` call in the run has returned, including
  signals delivered before the call, and waits durably when none is available.
  `.timeout(duration)` returns `None` when the deadline passes and consumes
  nothing. Which signal each call returns is derived from the run's history and
  the order of calls, so replay is deterministic. `wait_signal` is unchanged.
  `next_signal_avro_value` is the lossless Avro form.

## 4.32.0

### Changed

- `replay_now()` keeps its previous value after `wait_signal()` returns a
  delivery, on the first execution and on every replay. It no longer reads the
  `SignalApplied` time, which the Server records only when the resuming task
  completes, and a delivery that arrives with the current task no longer makes
  the clock unavailable. Grouped signal waits, query snapshot rules and the
  cancellation budget clock are unchanged. (durable-workflow/.github#215)

### Upgrade note

- In-flight runs that read `replay_now()` after a signal wait now replay the
  value from before the wait instead of the `SignalApplied` time. Version such
  code, or drain those runs, before upgrading workers.

## 4.31.0

### Changed

- `replay_now()` keeps its previous value after a scalar condition wait that
  returns `Satisfied`, on the first execution and on every replay. It no longer
  reads the `ConditionWaitSatisfied` time, which the Server records only when
  the resuming task completes. A condition timeout reads its
  `condition_timeout` `TimerFired` time. A Core `ConditionWaitTimedOut` is
  used only when its time equals that fire; otherwise, and for ordered-input
  timeouts, the value is unchanged. Query snapshot rules are unchanged.
  (durable-workflow/.github#215)

### Upgrade note

- In-flight runs that read `replay_now()` after a satisfied condition wait now
  replay the previous value instead of the `ConditionWaitSatisfied` time, and
  a timeout without its timeout timer evidence is unavailable. Version such
  code, or drain those runs, before upgrading workers.

## 4.30.0

### Security

- `Debug` output of `Client` and `ClientBuilder`, and of every type that
  contains a `Client` such as `WorkflowHandle`, no longer includes the shared,
  control or worker token. Earlier releases printed them in plain text, so
  `{:?}` in logs, panics or error reports could expose credentials. Tokens now
  appear as `"<redacted>"` when set, and user information, query and fragment
  in the base URL are redacted too. Rotate any token that may have been logged
  this way. (durable-workflow/sdk-rust#351)

### Added

- `Client::workflow_handle(workflow_id, run_id)` builds a `WorkflowHandle` for
  an existing workflow without contacting the Server. Use it to signal, query,
  update, cancel or wait for the result of a workflow that another process
  started. Without a run ID, calls follow the current run.
  (durable-workflow/sdk-rust#351)

## 4.29.0

### Added

- `replay_now()` returns the recorded selection decision time after
  `select()` or `select_keyed()` returns its validated winner. Repeated reads
  stay equal even when a competing operation completed later in history.
  (durable-workflow/.github#215)

### Upgrade note

- Version any workflow branch that changes its commands based on whether
  replay time is available after a selection before upgrading its workers.

## 4.28.0

### Added

- `replay_now()` advances when an ordinary persisted `parallel()` group consumes
  a mix of remote activities, plain timers, and child workflow results. It
  returns the recorded instant of the most recent consumed boundary, comparing
  at millisecond precision and choosing the first authored member on ties.
  The returned instant retains its original precision.
  (durable-workflow/.github#215)

### Upgrade note

- Existing workflows that branch on `Error::ReplayClockUnavailable` after
  one of these mixed groups can take a different branch after upgrade. Version
  that branch before upgrading workers if it can change the workflow's next
  commands.

## 4.27.0

### Added

- The `payload-protection` feature enables ProtectedValue v1 Avro payloads
  with application-held namespace keys. Supported values stay encrypted
  through Native Server task delivery, durable history and external storage.
  Rustdoc includes a runnable cold-worker key rotation guide.
  (durable-workflow/.github#217)

## 4.26.0

- Durable parallel groups can cancel eligible siblings after a failure or
  return every result and failure in declaration order. Workers opt in with
  `parallel_group_policies`. Use Native Server 3.32.0 or later for
  `cancel_remaining`. Existing `parallel()` groups keep running their
  siblings after a failure unless those siblings are cancelled.
  (durable-workflow/.github#232)

## 4.25.0

- **Upgrade note: replay clock at workflow entry.** `replay_now()` now
  returns the run's start time when it is read at workflow entry, before any
  durable step, whenever the Server sends the task's `replay_clock` entry
  instant (Server 3.6.0 and later). Earlier SDK releases reported the clock as
  unavailable there (`Error::ReplayClockUnavailable`). A running workflow whose
  code catches that unavailable error at entry and branches on it (for example
  with `.ok()` or `unwrap_or`) will take the other branch when it replays on
  the new SDK, which can change its next commands. Before upgrading workers,
  put such code behind workflow versioning (a version marker or a new workflow
  type) or let those runs finish. Code that reads the clock only after a
  durable step, or never catches the error, is unaffected. On Servers before
  3.30.0 (without server#1338), and on PHP Servers that send no carrier,
  queries and replayed-state update validations of workflows that read the
  clock at entry fail instead of answering, so upgrade the Server to 3.30.0
  alongside the SDK. The same applies on any Server when a query or
  validation task's carrier names another run than the task.

- **Upgrade note: timeout cleanup on mixed queues.** Server admits a start
  with `timeout_cleanup_seconds` when at least one live worker on its task
  queue advertises `timeout_cleanup`. It doesn't check the other workers, and
  any of them can claim the cleanup turn. Server refuses the cleanup marker
  from a worker that didn't advertise the capability, so an escaped
  interruption there is recorded as `failed` or `expired`. But a worker
  without timeout-cleanup support may never see the interruption: if its
  workflow code returns, the run is recorded as cleanup `completed` although
  no cleanup ran. Before starting opted-in runs on a queue, upgrade every
  worker on it to a supporting SDK with cooperative cancellation enabled: PHP
  SDK 3.31.0 or later (3.32.0 or later for the stricter marker rule), Rust SDK
  4.25.0 or later, Python SDK 2.24.0 or later.

- **Upgrade note: worker retries on HTTP 500.** A plain HTTP 500 from the
  Server, or a 500, 502, 503 or 504 with reason `server_error`, is now retried
  as transient instead of stopping the worker. With the default
  `recover_transient_outages(true)`, polls, the worker heartbeat and
  registration keep retrying past `WorkerRetryPolicy.max_retries` with the
  jittered backoff, and log a `tracing` error once the outage has lasted 60 s
  and every 5 minutes after. Retries wait at least as long as a 429 or 5xx
  `Retry-After` header asks, up to 30 s. A Server that keeps answering 500,
  for example because it is misconfigured, no longer makes `run` or
  `run_until` return: watch the worker's error logs, or call
  `.recover_transient_outages(false)` to keep the bounded behavior. A typed
  refusal with another non-retryable `reason`, `retryable: false`, 401, 403
  and other 4xx still stop the worker. Native Server 3.30.0 answers a runtime credential
  lookup that fails during a database failover with a retryable 503 and
  `Retry-After: 1`, which earlier SDK releases already retry.

- Worker interceptors also wrap update-validation tasks through
  `WorkerInterceptor::execute_update_validation_task`, with an
  `UpdateValidationInterceptorContext` (validation task id, attempt, workflow
  and run ids, workflow type, update name, trace carrier). The hook has a
  passthrough default. Interceptors see a read-only `UpdateValidationOutcome`
  and cannot change the validator's decision; an interceptor error, a skipped
  `next` or a dropped validation reports `update_validation_worker_failed`, so
  the update is not accepted.
  ([Durable Workflow #234](https://github.com/durable-workflow/.github/issues/234),
  [#226](https://github.com/durable-workflow/.github/issues/226))
- A running worker no longer exits when the Server answers HTTP 500 during a
  database failover ([cloud#752](https://github.com/durable-workflow/cloud/issues/752)).
  An untyped 500 (for example `{"message":"Server Error"}` or an empty or HTML
  body) and a 500, 502, 503 or 504 with reason `server_error` (the answer of
  Servers before 3.30.0 when the database is unavailable to authenticate a
  request) are now transient, like an untyped 502/503/504. Previously a 500 on a poll or the worker
  heartbeat was returned from `run`/`run_until` once `WorkerRetryPolicy.max_retries`
  was spent, and a 500 on an activity report was not resent. A typed 5xx
  refusal (another `reason`), `retryable: false`, 401, 403 and other 4xx stay
  fatal as before.
  - Worker retries now honor the Server's `Retry-After` header on a 429 or 5xx,
    as delta-seconds or an HTTP-date, capped at 30 s; the jittered backoff
    applies when it is absent.
  - A workflow-task completion or failure that hits a transient failure is
    resent unchanged (same task, lease owner and attempt) within
    `WorkerRetryPolicy.max_retries`, instead of being dropped until the task's
    lease expired. A definitive refusal of a resend ends no worse than not
    resending: the worker keeps running and the Server redelivers the task.

- `WorkflowContext::replay_now()` is available at ordinary workflow entry,
  before any durable step. It returns the `replay_clock` instant (`WorkerReplayClock`
  v1) that Server 3.6.0+ sends on workflow tasks: the run's own start, or a
  redrive successor's original start. The value is pinned to the run's stored
  rows, so every replay reads the same instant. A task without a valid carrier,
  or whose carrier names another run or disagrees with the history's start kind,
  keeps entry unavailable as before. A replayed-instance query or replayed update
  validator rebuilds the body with its own task's `replay_clock` attestation:
  the v1 object is used as on a workflow task, and an explicit `null` or an
  object refused for its own shape, schema, time or source keeps entry
  unavailable. An object refused only because it names another run than the
  task, or because the task has no run, is treated as an absent key and fails
  closed. When the query task omits the key (a Server before 3.30.0, without
  server#1338), or its object is treated as absent, and the rebuilt body reads
  `replay_now()` at entry, the query fails with `query_workflow_state_unavailable` (a validation
  task reports a worker failure), even if the body tolerated the unavailable
  result. `WorkflowHistory::replay_clock(carrier)` validates and
  supplies the carrier to offline replay. Update handler reads and the
  cancellation clock are unchanged.
  ([Durable Workflow #215](https://github.com/durable-workflow/.github/issues/215))

- Workers with cooperative cancellation enabled advertise the
  `timeout_cleanup` capability, version 1. A native Server can then admit
  starts that reserve time for deadline-triggered timeout cleanup on their
  queue. When workflow code lets the delivered timeout
  `Error::CooperativeCancellationRequested` escape, uncaught or returned
  unchanged (also by a saga whose compensations succeeded), the `fail_workflow` command carries
  `failure.interruption: "timeout_cleanup"`, and the Server records the cleanup
  as completed. Other failures, including wrapped interruptions and saga
  compensation failures, still record failed cleanup. Workers without
  cooperative cancellation are unchanged. `timeout_cleanup` is now reserved
  and cannot be added as a resource capability.
  ([Server #1201](https://github.com/durable-workflow/server/issues/1201))

- Workers accept ordered interceptors around workflow tasks, activities and
  queries with `Worker::interceptor` and `Worker::interceptors`. The first
  interceptor registered is the outermost. Contexts carry the worker, task
  queue, namespace and task identity; workflow-task contexts also expose
  replay state. Workflow-task interceptors see a read-only view of the
  commands: the worker always submits the commands the workflow produced and
  reports its own failure, which interceptors see as a read-only
  `WorkflowTaskFailure` (kind, message and debug text). An interceptor error
  after a successful task, or skipping `next`, fails the workflow task without
  recording anything. With cooperative cancellation, a replay an interceptor
  drops partway is not reported: the poll returns the error and the task's
  lease expires. Activity interceptors may transform arguments and results.
  Built-in execution telemetry stays outermost. See
  `examples/audit_interceptor.rs`.
  ([Durable Workflow #226](https://github.com/durable-workflow/.github/issues/226))

- Workers can register update validators with
  `Worker::register_update_validator` (or the Avro and replayed-state
  variants). The Server runs a validator before accepting the update; an
  `UpdateRejection` rejects it with reason `update_validator_rejected`, so the
  handler never runs and no acceptance is recorded. Validators are read-only:
  one that adds a workflow command is refused. A worker with validators
  advertises `update_validators` and `update_validation_tasks`, refuses a
  Server without synchronous update validation, and leases validation tasks
  through its multiplexed workflow poll, recorded as worker task metrics with
  `task_kind` `update_validation`. Inside the worker a refusal is
  `Error::UpdateRejection`. `Error::update_validator_rejection()`
  and `Error::is_update_validation_failed()` tell a rejection from a failed
  update. Low-level registration now accepts a list of validator names.
  ([Durable Workflow #234](https://github.com/durable-workflow/.github/issues/234))

## 4.24.0

- When a compatible Native Server enables ordered condition authoring, timed
  waits evaluate signal and successful update effects in durable receipt order
  before the original timer. In a selection, the first qualifying prefix
  competes with the original terminal event from a child or child-only group.
  Replay preserves the committed result.
  ([Durable Workflow #230](https://github.com/durable-workflow/.github/issues/230))

## 4.23.0

- Workers can request `ContinueAsNewTarget::Promoted` after Server confirms
  support for the current registration. Plain continue-as-new keeps the
  predecessor's build. If the queue has no eligible promoted build, the worker
  reports the refusal on the current attempt so the workflow task can retry.
  (durable-workflow/workflow#880)

## 4.22.1

- Replay mismatches from direct activity, local activity and timer calls report
  the authored filename and line where the future was created. The existing
  replay reason and sequence remain available.
- Require `url` 2.5.9 or later when resolving the SDK's HTTP dependencies
  ([RUSTSEC-2026-0592](https://rustsec.org/advisories/RUSTSEC-2026-0592.html)).

## 4.22.0

- A failed cluster-info read no longer stops a running worker. Startup
  discovery (query-task authority, Nexus cooperation) and the inline-payload
  policy read before a report retry a connection failure, timeout, 5xx or 429
  with the shared jittered backoff, uniform in `[0, min(4 s, 0.25 s *
  2^(n-1))]`, logging a `tracing` ERROR once the outage has lasted 60 s and
  every 5 minutes after, until it succeeds or the worker stops. An explicit
  `retryable: false`, 401, 403 and other refusals are still returned.
  `Client::cluster_info` and Clients outside a running worker make one attempt.
  When the cached payload policy (refreshed every 60 s) expires during such an
  outage, reports keep using the last-known policy and discovery is tried
  again 10 s later; only a worker that has no policy yet waits.
- An activity report the Server refuses as too large (413 `payload_too_large`)
  because it lowered its inline limit since the policy was cached is no longer
  lost. The worker forgets the policy, rediscovers it, encodes the same report
  again (externalizing payloads the new limit requires) and resends it once.
  A result that is still too large (refused again, above the upload limit, or
  with no payload storage) no longer stops the worker: the attempt is failed
  as a non-retryable `ActivityResultTooLarge` (`failure.type` and
  `failure.class`), as in the PHP SDK, and the worker keeps running.

- **BEHAVIOUR CHANGE: `Worker::recover_transient_outages` now defaults to
  `true`.** `run` and `run_until` keep running through transient Server
  outages instead of returning the error once `WorkerRetryPolicy.max_retries`
  is spent. Call `.recover_transient_outages(false)` to restore the previous
  bounded behavior.
- A running worker no longer exits on a transient Server outage (the Rust
  side of sdk-php#448). Native Server answers any storage failure, including
  warm-up, with `503 {"reason":"storage_unavailable"}`; after the default five
  retries `run` and `run_until` used to return that error. Transient failures
  are now a connection refused, reset or timed out; an upstream 502/503/504
  without a protocol body; a 503 with reason `storage_unavailable` or
  `backend_unavailable`; or any 5xx or 429 with `retryable: true`.
  `Worker::recover_transient_outages` is now on by default: poll and heartbeat
  retries continue past the retry budget for transients (a poll keeps its
  request identity) with the same fully jittered schedule rather than the
  fixed `max_backoff` delay, so workers do not retry in step; an outage that
  lasts 60 s is logged as a `tracing` error, then every 5 minutes, and a transient that escapes a poll lane, a task
  settlement or registration is logged with `tracing` and retried after a
  jittered wait, uniform in `[0, min(4 s, 0.25 s * 2^(n-1))]`. With the option
  on, only transients retry past the budget; an untyped 500 or a 429 without
  `retryable: true` is now returned once the budget is spent. An explicit
  `retryable: false`, 401, 403 and other refusals stop the worker with a
  `tracing` error event. `.recover_transient_outages(false)` restores the
  previous bounded behavior. 401 and 403 stop the worker, as in the PHP SDK;
  the Python SDK's pollers instead retry them so credentials can rotate.
- An activity completion, failure or `worker_lost` release that hits a
  transient failure is no longer lost. The worker resends the identical report
  with the same jittered backoff while the lease lasts, then logs a `tracing`
  error and leaves the attempt to the Server. A resend after the Server had
  already committed the first copy is answered by native Server 3.17 with
  `409 {"reason":"stale_attempt","recorded":false}` for this task, attempt and
  owner with every status `completed` (or `attempt_status` `failed`); the
  worker counts that as its own recorded outcome. Verified against the
  published `durableworkflow/server:3.17.0` image: the run completed with
  exactly one `ActivityCompleted`.

- A timeout, transport error, 429 or 5xx on the activity lease renewal made
  before the callback starts no longer drops the claimed task (#302, the Rust
  side of sdk-php#445). Previously the Worker gave up on the claim without
  completing, failing or releasing it, so the Server held the lease until it
  expired and, with one attempt, failed the workflow. The callback now starts
  under the poll's original grant, and lease maintenance retries the renewal
  after a fully jittered wait, uniform in `[0, min(4 s, 0.25 s * 2^n)]` after
  the n-th consecutive failure, the same schedule as the other SDKs. Each
  attempt spends at most half of the remaining grant. A delivered lease is now
  measured from the poll's start rather than its reply. A refusal or a changed
  claim identity still ends the claim before the callback starts. Recorded
  history and replay are unchanged.
- A claim whose renewal does not recover is now released explicitly instead of
  held silently until the lease expires. The Worker keeps a reserve at the end
  of the lease (at most 10 s and at most a fifth of the grant). Once renewal
  has failed and only that reserve is left, at start or later, it drops the
  callback future. Only after the callback has confirmed stopped, and only
  while more than a margin of the lease (at most 1 s) is left, it fails the
  attempt with `failure.type` `worker_lost`, `failure.class`
  `ActivityWorkerLost`, `non_retryable: false` and a message naming the local
  cause. A callback that blocks past that point is not released; the Server
  records `lease_expired`, so one attempt never runs twice. The Server's retry
  policy then acts at once, and `worker_lost` can be listed in
  `non_retryable_error_types`. A Server refusal such as `lease_expired`, as
  well as expiry and Worker shutdown, still ends the claim without a report.
  The default retry policy is unchanged.
- `ActivityFailure::lease_loss_reason()` returns a `LeaseLossReason`
  (`LeaseExpired`, `WorkerDeregistered` or `WorkerLost`, with `as_str()` giving
  `lease_expired`, `worker_deregistered` or `worker_lost`; the enum is
  `#[non_exhaustive]`) when an attempt lost its worker, and `None` otherwise.
  `WorkerLost` is a Worker release (`exception_type` `worker_lost`). For a
  lease the Server settled (`ActivityLeaseExpiredException`) it is the
  Server's recorded `failure_reason`, `LeaseExpired` by default. The Server
  records that reason beside the exception, so replay now copies it into
  `ActivityFailure::exception` as `failure_reason`, creating a minimal
  `{class, failure_reason}` descriptor when the event recorded no exception.
  No existing type changes.

- Worker egress is much smaller against a Server that supports it (#302).
  Requests now send `Accept-Encoding: gzip` and decode compressed answers
  (reqwest's `gzip` feature; native Server compresses JSON answers of 1 KiB or
  more, server#1261). Worker-plane requests also send
  `X-Durable-Workflow-Server-Capabilities-Digest` with the digest of the
  capabilities this Client holds, or `none` (server#1262). The Server then
  replaces each repeated ~17 KB `server_capabilities` copy with that digest,
  or tags a full copy with a `digest` member when the digest changed. The SDK
  captures the digest and object when it sends each request and restores that
  request's answer, success or error, at the top level and up to two objects
  deep, before anything reads it. A tagged copy is stripped of `digest` and
  used for later requests, so overlapping requests across a rolling deploy each
  restore their own capabilities. A digest string that matches neither the
  request's digest nor a tagged copy in the same answer makes the Client
  forget its held digest. Only a task poll, idempotent by its poll request ID,
  is resent once with `none`. Any other request (a completion, failure,
  heartbeat, start or signal) is never resent: its answer is kept as received,
  because a completion's answer can carry the next leased task, and the full
  capabilities are read with `GET /api/cluster/info`
  (`worker_protocol.server_capabilities`) and put in place of the unknown
  digest. If that read fails, the answer is still used without the field and
  later requests learn the capabilities again; the request never fails. A
  poll whose resend names an unknown digest again is `Error::Protocol` with
  reason `server_capabilities_digest_unknown`.
  Decoded response bodies are capped at 128 MiB by default
  (`ClientBuilder::max_response_bytes`); a larger body stops being read and
  fails with the new `Error::ResponseBodyTooLarge`, so a small gzip answer
  cannot expand without bound. Older
  Servers ignore both headers and answer in full. In a lab run of one
  start, one 1 KiB activity and one result per workflow against native Server
  main (43ad8d8f), response bytes per workflow fell from about 159 KB to 8.8 KB
  for the worker and from 19 KB to 4.7 KB for the caller.

## 4.21.0

- `Client::signal_with_start` starts a workflow or reuses its open run and
  records one signal on it in a single Server transaction, so the run cannot
  close between a separate start and signal (durable-workflow/.github#222,
  server#1133). It needs native Server 3.15.0 or later, the first release
  that advertises `capabilities.signal_with_start`, and returns
  `Error::SignalWithStartUnavailable` before sending otherwise.
  `SignalWithStartOptions` carries the start deadlines, `OpenRunPolicy`
  (`UseExisting` by default, or `Fail`), `ClosedRunPolicy` (`Reject` by
  default, or `StartNewRun` to start a fresh run after a closed one), the
  signal's command key (generated as `sdk-rust-signal-with-start-<uuid>` when
  omitted) and a business key. A retry with the same key returns the original
  receipt, even after the run closed. `Error::signal_with_start_refusal()`
  names the Server's reason for every refusal; nothing was written for any of
  them.
- Workflow code can signal another workflow durably with
  `WorkflowContext::signal_external_workflow(workflow_id, signal_name, args)`
  (add `.run_id(..)` to target one run), the Rust slice of
  durable-workflow/.github#223. It emits the `signal_external_workflow` command
  and resolves to an `ExternalSignalResult` read from the sender's own history
  (`ExternalSignalRequested`, then `ExternalSignalDelivered` or
  `ExternalSignalFailed` at the same sequence, Server #1134). A failed delivery
  is a returned value with `outcome` `TargetNotFound`, `TargetClosed` or
  `Rejected` and a stable `reason`, not an error. Replay never sends the signal
  again; a different target, run, signal name or arguments at the recorded
  sequence is `Error::NonDeterministicReplay`. The Worker reads
  `signal_external_workflow` from each workflow poll's `server_capabilities`,
  which native Server 3.15.0 and later advertise; without it the call returns
  `Error::SignalExternalWorkflowUnavailable` before anything is submitted, and
  a workflow that returns that error fails its workflow task, not its run. An
  invalid target or signal name (a blank name, a control character, more than
  191 characters or 255 bytes, as the Server refuses) returns
  `Error::InvalidExternalSignal` in workflow code before any command is
  emitted.

## 4.20.0

- A signal or update refused with HTTP 409 `request_id_ambiguous` is now typed:
  `Error::is_request_id_ambiguous()` and `Error::request_id_ambiguous()` return
  a `RequestIdAmbiguous` with the sent key, even when the Server does not echo
  it (durable-workflow/.github#216). The Server answers this when a key
  retained before it compared intent matches more than one command. Nothing
  was written and no receipt was selected. It is never resent and is not a
  `request_id_conflict`. `Error::Http` matching is unchanged.
- `Client::update_workflow_receipt` and `WorkflowHandle::update_receipt` send
  the same update as `update_workflow` and return the full receipt, including
  `retained` and `intent_verified`. A legacy readback (`retained: true`,
  `intent_verified: false`) is not a verified match, and the result-only
  methods cannot show that. A pending update is returned as its receipt.
- A workflow-task completion the Server refuses because recording it would
  exceed its history-transaction budget (HTTP 409 with reason
  `history_transaction_limit_exceeded` or `completion_budget_exceeded`) now
  returns `Error::WorkflowTaskHistoryLimitExceeded`, carrying the Server's
  `limit_kind`, measured `current_value` and `configured_limit` (native Server
  3.13.0 names all three). A `Worker` never resends that completion: it
  completes the same task once with a non-retryable `fail_workflow` command
  whose message starts with `Structural limit exceeded: <limit kind>:`, so the
  run fails with failure category `structural_limit`. Before, the worker loop
  surfaced the HTTP 409 and the run never progressed. This happens only when a
  Server's `DW_V2_LIMIT_HISTORY_TRANSACTION_BYTES` (or its event or row budget)
  is below what a completion records; native Server 3.13.0's default budget is
  four times the completion size limit (durable-workflow/.github#228).
- `testing::WorkflowEnvironment::replay` accepts a history that closed with
  the structural-limit `WorkflowFailed` a Worker records for a refused
  completion (413 or 409). The refused commands were never recorded, so replay
  reports them with `completed: true` instead of an `unrecorded_command`
  divergence. Any other recorded failure is checked as before.

## 4.19.0

- `WorkflowContext::schedule_origin()` returns the schedule fire that started
  the run as a `ScheduleOrigin` (`schedule_id`, `occurrence_time`,
  `trigger_number`), or `None` for a run no schedule started
  (durable-workflow/.github#243). It reads the run's `ScheduleTriggered`
  history event, so it is available on the first workflow task and identical
  on replay. `occurrence_time` is the time the scheduler evaluated (the
  jittered fire time for a tick, the enumerated time for a backfill), not the
  run's start time, and is `None` for a manual trigger. Histories without the
  event read `None`, so existing runs replay unchanged.

## 4.18.0

- The default `msrv-1-86` feature retains the existing compiler-compatibility
  dependency pin. Modern hosts can disable it to compose the SDK with native
  Server's newer official Avro dependency. Rust 1.86 consumers that disable
  default features must explicitly enable `msrv-1-86`; an unpinned fresh graph
  can require a newer compiler.

- Service activity contexts expose negotiated, immutable acknowledged-heartbeat
  checkpoint details and a typed acknowledgement time. Unsupported claims stay
  unavailable, separately from a supported claim with no checkpoint. Heartbeat
  writes do not optimistically advance the received snapshot.

## 4.17.0

- Workflow code can use `ctx.logger()` to send new-execution observations to
  the application's `tracing` subscriber with namespace/workflow/run identity.
  Committed replay, query reconstruction and discarded invocations stay quiet.
  `ctx.replay_state()` exposes the live consumed-history boundary. Logs from
  uncommitted task attempts may repeat on retry; handlers must be nonblocking.

## 4.16.0

- Completion payload planning reads the optional advertised
  `limits.max_workflow_task_completion_bytes` separately from ordinary request
  and per-value limits. Individually valid inline batches no longer demand
  unavailable external storage when the Server advertises this allowance and
  storage is explicitly unconfigured, disabled or unsupported. Missing fields
  retain the conservative ordinary cap; malformed fields refuse completion
  planning before uploads. Server #1136 publication and installed fan-out and
  over-limit qualification remain required for delivery of SDK #254.

- Worker metrics emit the revision-2 schedule-to-start histogram in seconds
  for workflow and activity claims when the Server advertises
  `claimed_task_ready_age`. Missing or invalid producer values are omitted.
  Prometheus export uses only the task kind and task queue labels.

## 4.15.0

- All workflow and run routes encode each identifier or name as one path
  segment. Empty identifiers and `.` or `..` segments return
  `Error::InvalidPathSegment` before any HTTP request, including capability
  discovery for cooperative cancellation.

- Cooperative cancellation now reads the optional top-level `cause` of the
  portable cancellation context (workflow#863, workflow#1129). A
  timeout-cleanup request (`cause: "timeout"`: the run passed its work
  deadline and is now in cleanup) arrives through the existing
  `Error::CooperativeCancellationRequested`, so existing
  `Error::CooperativeCancellationRequested(_)` arms, such as saga
  compensation, run for it unchanged. There is no new `Error` variant. Tell
  the two apart with the new `#[non_exhaustive]` `CancellationCause`:
  `Requested` for an ordinary request (`cause` absent or `"cancellation"`) or
  `Timeout`. The request's cleanup deadline is its existing
  `cleanup_deadline_at`. `CancellationRequest::cause()`, `CancellationContext::cause()` and `is_timeout()`
  read it from the context. A context with any other `cause` is refused as
  `Error::InvalidCooperativeCancellation`. The cause is never inherited: a
  descendant cancelled under the request, scoped or not, carries no `cause`
  and is an ordinary cancellation, even when its scope origin's root context
  carries `cause: "timeout"`. `CancellationContext::to_value()` writes `cause`
  back exactly as read, including an explicit `"cancellation"`, and an
  ordinary context's output is unchanged.

  `CancellationRequest::cause()` derives the discriminator from the existing
  context, preserving stable 4.x struct literals and exhaustive destructuring.
  This parser support is experimental. Service-mode timeout-cleanup admission
  and execution require the upstream Core/native implementation and separate
  published-artifact qualification.

- A workflow-task completion that native Server 3.6.0 refuses as too large
  (HTTP 413, `limit_kind: workflow_task_completion_bytes`, server#1152,
  durable-workflow/.github#228) is now a typed, non-retryable outcome.
  `Client::complete_workflow_task` returns the new
  `Error::WorkflowTaskCompletionTooLarge` with the Server's limit, the encoded
  request size and the Server's message, and the request is never resent. A
  `Worker` no longer leaves the task to be redelivered into the same refusal:
  it completes the task once with a non-retryable `fail_workflow` command whose
  message starts with `Structural limit exceeded:`, so the run fails with
  failure category `structural_limit` and guidance to split the fan-out, use
  child workflows or continue as new. Other 413 and 5xx responses are
  unchanged. The README documents the completion size limit.

  **Known transport limitation:** this typed failure requires the Server's
  HTTP 413 to reach the worker. An aggregate over-limit request can currently
  lose that response and return a transport error instead. Automatic
  structural failure for that path is not yet qualified. The Server response
  correction and published-artifact controls remain open in
  [the fan-out issue](https://github.com/durable-workflow/.github/issues/228).

- An update whose wait ends before its handler finishes now returns
  `Error::UpdateStillPending` instead of `Ok(Null)` (durable-workflow/.github#212).
  `update_workflow` used to return the Server's `result: null` for a 202
  `wait_timed_out` receipt, so a pending update looked like a handler that
  returned null. The error carries the `update_id`, `request_id`, current
  `run_id`, `update_status` and full receipt; a real null result is still
  `Ok(Null)`. `update_workflow_avro_value` returns the same error instead of a
  `missing_payload_envelope` codec error.

- `Client::update_outcome`, `Client::update_outcome_avro_value` and
  `Client::update_outcome_receipt` (and `WorkflowHandle::update_outcome`) read an
  accepted update's outcome later by its update id, without submitting it
  again (server#1131). They need a Server that advertises
  `update_outcome_reads` (native 3.6.0 and later) and return
  `Error::UpdateOutcomeReadsUnavailable` otherwise, before reading anything. A
  still-running update returns `Error::UpdateStillPending` with a hint to read
  again by update id. A failed update is `Error::Http` 422, and
  `Error::is_update_not_found()` detects 404 `update_not_found`. An empty, `.`
  or `..` workflow id or update id is refused before any request, so a read
  can't collapse onto another route. A successful answer that isn't a receipt
  for the requested update (matching `update_id` and an `update_status`), or a
  non-completed receipt where an outcome was expected, returns
  `Error::UnrecognizedUpdateOutcome` instead of a value.

- `describe_workflow` and `update_workflow` (and `update_workflow_avro_value`)
  percent-encode the workflow id, and the update name, as one path segment.
  Before, they were put into the path raw, so an id containing `/`, `?` or `#`
  addressed a different route. An empty, `.` or `..` id or update name now
  returns `Error::InvalidPathSegment` before any request; `..` would otherwise
  have described or updated another route. Found in the security review of
  sdk-rust#243 (durable-workflow/.github#212).

- A `request_id_conflict` refusal from native Server 3.9.0 (server#934,
  server#1191) now names the key that was sent. Native doesn't echo the key, so
  `Error::request_id()` returned `None` and `RequestIdConflict::request_id` was
  empty. The SDK now adds the sent key to the refusal body when the Server
  doesn't echo it. The error is still `Error::Http` with status 409, it is sent
  once and never resent, and `RequestIdConflict` documents native's `conflict`
  parts (`name`, `arguments`, `target_or_arguments`). The README describes
  request IDs and the `command_request_keys` capability. Older Servers are
  unaffected.

- Replay ignores the activity cancellations a run's own close records
  (durable-workflow/server#1193, durable-workflow/workflow#1117). When a run
  completes, fails or continues as new, Workflow 2.28.0 (and Server with
  server#1193) records `ActivityCancelled` with `cancellation_reason: run_closed`
  for each activity it never awaited, such as a `select()` loser. Replay now
  leaves that activity open instead of treating the cancellation as an outcome:
  a handled `all()` failure is no longer replaced by a lower-index member
  cancelled at close. The new `abandoned_activities` key on `WorkflowCompleted`,
  `WorkflowFailed` and `WorkflowContinuedAsNew` is accepted. Activity workers
  already treat a `run_closed` heartbeat or late outcome (`recorded: false`) as
  final; new tests cover it, including an abandon-policy activity that keeps
  running after close.

## 4.14.0

- Workers with a sticky cache advertise `sticky_history_suffix` (#234,
  server#1017). On Server 3.5.0 or later, a sticky hit receives only the history
  after the sequence the worker cached, instead of the full history on every
  workflow task. A suffix is used only when it continues the cached history
  exactly; otherwise the worker drops the entry and refetches full history.

## 4.13.0

- Local activities no longer retry with zero delay once their backoff list runs out.
  Each later retry repeats the final backoff entry, as Server-scheduled activities
  do (durable-workflow/.github#219).
- Reject malformed supplied shared, control and worker static tokens during
  client construction, including unused or masked options. Diagnostics name
  only the option. Empty tokens and valid token bytes retain their precedence.

- Add `Client::get_run_activities` with typed run activity and attempt metadata,
  preserving unavailable fields, diagnostic authority and heartbeat progress.

## 4.12.0

- Keep one in-flight poll per task family while filling the configured workflow
  and activity execution slots (#199). A received task finishes hydration and
  initial lease confirmation before polling refills a spare slot. Its execution
  slot stays occupied through completion reporting, so slow callbacks can run
  concurrently without multiplying idle long polls.

- Reuse worker-authenticated activity lease capability observations instead of
  fetching `/cluster/info` for every activity (#199). Client clones share one
  discovery when needed and refresh only after an explicit capability refusal. Original claim,
  ownership and deadline validation still apply to every renewal.

- Add a public raw request API for tools that must reach every Server route
  and report its response unchanged (#180). `Client::control_plane_request`
  and `Client::worker_plane_request` take a `RawRequest` (path segments the
  SDK percent-encodes, query pairs, a verbatim JSON body, a timeout and
  optional version-header overrides) and return a `RawResponse` for every
  HTTP status, with the exact body bytes and all headers.
  `RawResponse::error_for_status` gives the same `Error::Http` or
  `Error::Protocol` a typed call would, and `refusal()` decodes `reason`,
  `rejection_reason`, `message`, `error` and `validation_errors`. Raw
  requests make one attempt and never rewrite bodies. Worker-plane 2xx
  responses must echo a same-major, equal-or-newer-minor protocol version in
  both the header and the body. Typed methods remain the API for
  applications.
- Add `ClientBuilder::danger_accept_invalid_certs` for self-hosted Servers
  whose certificates cannot be verified. It defaults to `false`; prefer
  `additional_root_certificates_pem` for a private CA.
- Replay condition-wait histories in which the Server recorded a second open
  of a wait that was still open (#191, #192). A wait is now linked to the
  same logical wait by its state when the next open was recorded: if it was
  still open, the next open is a repeated open. So an orphaned duplicate whose
  timer fires later no longer fails replay with
  `condition_wait_reopened_after_timeout` (the sdk-php#283 shape). On PHP
  Server 2.x, condition members of one `parallel` or `select` group woken by
  one signal no longer fail the next task with
  `condition_wait_group_reopen_mismatch`, and each member consumes its own
  reopen, including when another member such as a timer sits between them
  (#194). A pending scope cancellation over such a group selects its original
  members by sequence. A wait that timed out before the next open still ends
  it. Both histories were refused by 4.11.1 as well.

## 4.11.2

- A `wait_condition` timeout now runs from the first time the wait opens
  (#187, parity with sdk-php#269). The Server wakes an open condition wait on
  any signal and records it satisfied. When the predicate was still false, the
  worker reopened the wait with the full `timeout_seconds`, so each
  non-matching signal pushed the deadline back. The worker now reopens with
  the time remaining since the first `ConditionWaitOpened`, rounded up to whole
  seconds and never below zero; a reopen after the deadline opens with a zero
  timeout so the Server resolves it as timed out. A condition wait inside a
  `parallel` or `select` group reopens with its authored timeout, as sdk-php
  does, because the PHP Server accepts a grouped reopen only when its timeout
  equals the original open's (#189). Histories whose reopens
  carry the full timeout still replay, and a reopen longer than the authored
  timeout is still refused. A reopen links only to the same logical wait
  (`condition_wait_occurrence_id`), so a separate wait that follows a timed-out
  one measures from its own open. This needs no Server change. Rolling deploys
  and rollback: workers on 4.11.1 or earlier refuse a history whose reopen
  records less than the authored timeout (`condition_wait_timeout_mismatch`),
  so keep those runs on fixed workers.
- Parse JSON floats with correct rounding by enabling serde_json's
  `float_roundtrip` feature (#181). Without it, some 16 to 17
  significant-digit doubles in Server JSON decoded one ULP off, for example
  `1.4820142857142857` became `1.4820142857142855`. Replay compared those
  values with the workflow's own floats, so a recorded float search attribute
  could fail as `search_attribute_value_mismatch`. Other JSON numbers read
  from Server responses and history had the same drift. Avro payloads
  (arguments, results, memos, query and update values) carry binary doubles
  and were not affected. Cargo unifies features, so this applies to every
  serde_json user in a worker binary; float parsing is slightly slower.
- Qualify replay of Workflow 2.19 redrive successors that reuse
  `MemoUpserted`, `SearchAttributesUpserted` or an applied signal wait
  (`SignalWaitOpened`, `SignalReceived`, `SignalApplied`). Values replay
  unchanged and nothing is re-emitted. A reused prefix always precedes any
  cancellation delivered on the successor, so these events never change
  `remaining()`.
- Keep managed workers polling when a workflow-task completion or failure
  report receives a non-recorded `run_closed` receipt for the same task,
  attempt and run, for example after the run was cancelled while the report
  was in flight. The receipt must carry `recorded=false`, the exact task,
  attempt and `run_id`, a terminal `run_status`, the `stop_reason` it implies
  and `can_continue=false`, as native Server 3.0.5 sends (server#994).
  Native 3.0.4's `run_closed` body lacks `recorded` and `run_id` and still
  surfaces, as do recorded, mismatched and other conflicts. Direct client
  calls keep the original HTTP error.
- Correction to 4.11.1: its cancellation-clock fixture was not a valid redrive
  successor history. It had no redrive `WorkflowStarted` and placed the
  cancellation before the reused prefix. Reused times are not observable through
  `remaining()` in valid redrive histories: the reused prefix always precedes
  the successor's cancellation delivery, so `remaining()` is the cleanup
  deadline less that delivery. Preferring `reused_recorded_at` changes no
  observable result, and 4.11.1 does not restore any cleanup budget. Reused
  activity completions, fired timers, side effects and version markers are now
  qualified with valid Workflow 2.19 successor histories. The 4.11.1 markers and
  timer fixtures also lacked the redrive envelope. Each redrive fixture must
  either pass the successor check or be one of the named 4.11.1 exceptions. The
  check binds the full redrive `WorkflowStarted` envelope, each event's run and
  instance, and the successor's cancellation request and delivery.

## 4.11.1

- Advance the cooperative cancellation clock to a redrive-reused step's
  original `reused_recorded_at` time instead of the time the successor run
  copied it, matching Core, so `remaining()` after reused activity completions
  or fired timers no longer loses the redrive delay from its cleanup budget.

## 4.11.0

- Keep managed workers polling when a workflow-task completion or failure
  report receives a non-recorded `task_not_leased` receipt for the same task,
  attempt and run, for example after the run was cancelled. Recorded,
  mismatched and other conflicts still surface, and direct client calls keep
  the original HTTP error.
- Fill `WorkflowFailed` and `WorkflowTimedOut` results from the run's terminal
  history event when a terminal description carries no failure detail or timeout
  reason, as native Server 3.0.1 does. The error type, message, retry flag and
  `run_timeout`/`execution_timeout` reason are restored. Complete descriptions
  and cancelled or terminated runs never read history, and an unreadable history
  keeps the description-only outcome.

## 4.10.3

- Declare minimum stable Server releases per major, including native Server 3.x
  from 3.0.2, without changing the existing 2.x fields, worker protocol or
  capabilities. Native 3.0.0 and 3.0.1 are not declared because their run
  descriptions omit terminal failure detail (server#967).
  Validate the complete additive map before publication and retain it in release
  evidence alongside the published crate.

## 4.10.2

- Keep managed workers polling when a history-wait or workflow-task failure
  report receives the original task, attempt and run's terminal timeout receipt.
  Apply the same strict HTTP 409 identity check as command completions, discard
  provisional sticky state, and preserve other refusals and direct client errors.

## 4.10.1

- Preserve valid outer workflow-failure messages when a nested exception message
  is absent or blank, matching published Server fallback semantics. Keep supplied
  small report fields unchanged, while reducing redundant outer copies when a
  lower encoded-body budget requires it. Preserve type, retry flags and claim IDs.

## 4.10.0

- Bound outgoing activity, workflow-task and terminal workflow failure messages,
  stacks and combined diagnostic data, with visible truncation and original-size
  diagnostics. Enforce a 1 MiB complete encoded report cap or a lower known
  transport limit after JSON escaping. Preserve claim identity, original type and
  retry semantics; refuse unfit required data as a typed reporting error.
- Expose structured activity and workflow-task reporting over existing Server
  failure fields. Keep valid Avro details whole or omit them with a marker.
  Bound local messages before workflow observation so committed replay matches.
- Keep composed one-tick workers on the normal thread stack with optional
  telemetry and cooperative polling. Reporting refusals discard provisional
  sticky state and remain distinct from application failures.

## 4.9.0

- Expose optional immutable activity execution, workflow instance and run IDs
  from the original claim, including worker-session activities. Preserve absence
  on older claims without deriving stable identity from task or attempt IDs.
  Inline local callbacks expose their received parent workflow/run IDs and no
  Server activity ID; Server-free tests report no Server identities.

## 4.8.0

- Expose immutable `ActivityContext::retry_info()` with the original attempt
  number and received retry policy, including unknown fields. Distinguish bounded,
  explicit unlimited and unknown attempt budgets and check the final configured
  attempt without promising retry admission. Preserve public task struct literals,
  existing worker execution semantics and Rust 1.86 compatibility.

## 4.7.0

- Add pluggable client/worker metrics recorders with a no-op default and the six
  stable shared SDK counter/histogram names, count/second units and exact labels.
  Observe logical requests, polls and workflow/activity/query dispatches without
  exposing IDs, payloads, credentials or query strings in core tags. Unknown
  routes use a bounded fallback. Workers inherit or explicitly override recording;
  recorder panics cannot change SDK results.
- Add the optional `metrics-prometheus` adapter using a dedicated official
  Prometheus registry, plus a runnable export recipe and pinned shared-contract
  acceptance. New Rust client outcomes are ok/http_error/bridge_rejected,
  TransportError/TimeoutError/SdkError/pending; poll outcomes are
  task/empty/backpressure/error, and task outcomes completed/failed/expired.

## 4.6.0

- Add typed one-page workflow listing and selected-run history reads over the
  published APIs, including search attributes and unchanged Server validation.
  Add lazy async iterators that preserve namespace/run/filter identity and
  hold one page at a time. Propagate page errors and detect repeated/cyclic
  tokens with bounded state; retain the existing complete-history export helper.
- Document single-page versus complete enumeration, active status-bucket
  filtering, query identity, termination and consistency limits. Add a read-only
  pagination example and real filtered multi-page list/history acceptance.

## 4.5.0

- Add Server-free `testing::WorkflowEnvironment` and `WorkflowHistory` for
  deployment replay and in-process workflow/activity tests. Reuse the worker's
  codec, marker and persisted-selection replay paths; report typed divergence
  sequences and recorded/produced identities. Import CLI exports or complete
  history API responses, and export resolved payloads with the Client helper.
- Execute real/mocked activities with authored retry policies and typed terminal
  failures; skip durable timers and retry delays. Unsupported external runtime
  operations and activity timeout simulation fail explicitly. Document the
  supported execution model, determinism rules and runnable test examples.

## 4.4.0

- Add `ClientBuilder::additional_root_certificates_pem` for self-hosted Servers
  and proxies using private certificate authorities. Additional roots apply to
  every request while preserving bundled public roots and hostname checks.

## 4.3.1

- Enforce the configured workflow and activity concurrency limits in ordinary
  workers and report heartbeat availability from in-flight tasks. Defaults stay
  at 10 for each task family; workers now use those slots instead of executing
  workflows and ordinary activities serially. Set either limit to 1 for serial
  execution. Claimed tasks retain their slot through loading and settlement.

## 4.3.0

- Add `ActivityError` for application-defined activity failure types and explicit
  non-retryable outcomes. Ordinary, cooperative and local activity workers
  preserve these fields so activity retry policies can match the authored type.
  Low-level callers can use `Client::fail_activity_task_with_error`.

## 4.2.2

- Require patched TLS certificate verification and root bundles that reject
  the compromised emSign intermediates. Apply the minimum versions to library
  consumers as well as this repository's lockfile, preserving normal hostname
  validation and configured private certificate authorities.

## 4.2.1

- Start the runtime activity lease maintainer before callback entry. A temporary
  blocking callback no longer strands the maintainer in the polling task's
  scheduler slot when a spare Tokio executor thread is available. Original
  claim, timeout, shutdown and late-publication fences remain unchanged.
- Clarify that async callbacks must still yield to Tokio. Blocking I/O and CPU
  work need `spawn_blocking` and their own cancellation or process boundary;
  dropping a future cannot stop a detached thread or reverse an external effect.

## 4.2.0

- Let a select-member cancellation request complete within its original workflow
  task so subsequent workflow commands can commit. The unit result does not
  report that cancellation won a race: recorded history still governs the
  member outcome, replay validation and `await_result()`.
- Add a bounded activity lease-renewal client request behind affirmative
  runtime discovery. It uses worker credentials and preserves original claim
  identity without recording application progress.
- Automatically maintain activity claims when the runtime advertises the lease
  renewal capability. Preserve original business and heartbeat deadlines, session
  identity and TTL, callback shutdown and late-publication fences through payload
  loading, callbacks and settlement. Application progress still requires genuine
  heartbeats. Published long-activity and killed-worker acceptance remain pending.

## 4.1.0

- Add optional execution spans and application log correlation for workflow,
  query and actual activity attempts. The default build has no OpenTelemetry
  dependency. Applications own providers, propagators, exporters and shutdown.
- Propagate bounded W3C contexts only when actual Server discovery advertises
  the optional observability capability. Run origins parent tasks; validated
  dispatch, command and outcome contexts become links after original authority
  fences. Baggage defaults empty and is excluded from links.
- Restore Tokio context on yield, completion, cancellation and panic. Cold
  replay does not emit attempts for completed activities. Existing request IDs,
  task identities, business values and retry budgets retain their meaning.

## 4.0.0

- Author Nexus service calls with deterministic intent, typed Avro outcomes,
  original call identities and deadlines. Explicit acceptance-only calls keep
  their admission snapshot across cold replay. Synchronous calls wait for the
  committed result or typed failure.
- Deliver cooperative cancellation at the original service call after confirming
  the installed runtime capability. Preserve canonical cancellation identity,
  cleanup deadlines and matching-claim ownership through cold recovery.
- Add `Error::NexusOperationFailed` and `CancellationCallKind::ServiceOperation`.
  Mark both enums `non_exhaustive`; downstream matches must include a fallback
  arm. This is the Rust 4 migration boundary.
- Retain optional observability metadata on public workflow, activity and query
  task models, and optional activity workflow/run/execution identities. Direct
  task struct literals must initialize the new fields. The metadata remains
  untrusted and does not enable tracing or affect execution authority.

## 3.5.6

- Refuse incompatible typed workflow entry arguments before invoking workflow
  code, including cold replay with recorded history. Preserve the original task,
  input and history for diagnosis and compatible-code recovery; exceptions from
  an invoked workflow handler remain ordinary workflow failures.
- Advertise pre-entry argument validation so supporting Servers can safely
  select a compatible worker after a definition changes. Server 2.9.9 or later
  provides the corresponding replay-blocked classification and recovery path;
  older Servers retain their existing failure handling.

## 3.5.5

- Fence managed queries with their original claim and caller deadline before
  external loading, replay, handler entry and outcome submission. Protocol 1.20
  observes authority without renewing it. Expiry and unavailable authority drop
  yielding work without sending a fabricated failure acknowledgement.
- Add `Worker::require_query_task_authority(true)` for pre-registration refusal
  when strong query authority is unavailable. Explicit 1.19 and older Servers
  retain their documented weaker timing behavior. Public `QueryTask` construction
  and direct Client completion/receipt operations stay compatible.
- Synchronous or CPU-bound handlers cannot be interrupted while they block, but
  their results are fenced after the callback returns.

## 3.5.4

- Retry explicitly deferred workflow completions after backend lock pressure when
  the response proves the same task, attempt and lease owner and `recorded=false`.
  Preserve the serialized decision and honor the Server's delay without running
  the handler again. Shutdown and the original cooperative cleanup deadline bound
  recovery, and stale lease refusals remain errors.

## 3.5.3

- Preserve all explicit activity backoff entries independently of the finite
  attempt budget, allowing matching authoring of published PHP retry snapshots.
  Defaults and exact replay comparison remain unchanged, including unused
  entries, attempt budgets, timeouts and non-retryable error types.

## 3.5.2

- Supervise external activity input loading within the original lease and
  execution deadlines. Protocol 1.20 confirms the exact task, attempt, owner
  and authenticated namespace before, during and after loading, and before
  callback entry. Unconfirmed authority, expiry, shutdown and dropped polls
  stop loading without invoking application code. Observation does not renew
  the lease or record application progress.
- Preserve explicit protocol 1.19 ordinary support using immutable original
  local bounds, without requesting an unsupported status endpoint. This path
  cannot observe live revocation or ownership. Keep the Client's total transfer
  budget separate from claim deadlines and preserve runtime outcome fencing.

## 3.5.1

- Confirm and renew the exact workflow task claim while loading external inputs
  and paged history. Abort loading on lost authority or Worker shutdown before
  workflow code executes. Preserve the selected Client timeout across the whole
  claimed transfer, without restarting it on renewal.
- Reuse bounded, verified payload bytes within a cooperative claim's canonical
  cancellation refresh. Keep the original cancellation identity, cleanup deadline
  and committed delivery boundary. Dropped polls retain no renewal task, and
  ordinary Worker shutdown finishes normally during input loading.

## 3.5.0

- Default worker requests and metadata to protocol 1.20. Select
  `WorkerProtocolVersion::V119` with `ClientBuilder::worker_protocol_version`
  for an older Server. Keep optional capabilities explicit and refuse
  cooperative registration from an explicit 1.19 client before sending it.
  Preserve control-plane protocol 2 and the existing command and feature floors.

## 3.4.4

- Reject duplicate workflow, activity, query and update handler names before
  contacting Server. Dynamic, typed, Avro and replayed adapters share their
  handler namespaces. Preserve the original registration and report both source
  locations and adapters through `DuplicateRegistrationError` from local
  validation. Existing registration method signatures and the `Error` enum
  remain unchanged. Startup returns its existing `WorkerLoop` error with the
  duplicate diagnostic. `validate_registration` provides an explicit local
  check, also enforced by every worker startup and polling entry point.
  Query/update names remain scoped to their workflow type.

## 3.4.3

- Replay consistent historical patch markers written by older workers at their
  original positions. Repeated calls consume matching aliases without skipping
  intervening operations or changing recorded history and timestamps. Fresh
  decisions remain deduplicated. Reject conflicting selected versions, malformed
  ranges and duplicate records of one physical command. A failed supported-range
  check leaves replay at its original boundary.

## 3.4.2

- Select the original branch when a patch is added before an unmarked recorded
  operation or to an already completed workflow. Preserve the original command
  and its sequence, reuse the decision for repeated calls, and reject supported
  ranges that exclude the recorded decision.

## 3.4.1

- Send remote activity heartbeat details as the bounded JSON progress map
  accepted by Server, matching PHP and Python. Preserve integer, fractional,
  boolean, null and Unicode metadata in both ordinary and cooperative workers.
  Valid progress no longer becomes an oversized encoded envelope that Server
  rejects while the activity's heartbeat deadline expires.

## 3.4.0

- Add explicit `Worker::sticky_cache(StickyCacheOptions)` with entry and encoded
  history byte limits, LRU eviction, TTL, build identity and cache counters.
  Cache only immutable durable wire history and decode fresh replay snapshots.
  Validate current-lease tail cursors and fall back to complete cold history
  after expiry, eviction, invalid cursors or process loss. Clear terminal and
  stopped-worker entries. Default workers continue to replay complete history.
- Keep canonical cancellation delivery authoritative when caching is enabled.
  Require confirmed sticky registration before polling.
- Recognize buffered control-plane signal application markers separately from
  authored signal waits. Preserve their outer history sequence without treating
  it as a workflow command sequence during cold or warm replay.
- Add a runnable sticky execution example. Use Server 2.5.10 or newer.

## 3.3.3

- Preserve the original signal argument vector when matching its application
  marker. Empty signals apply as `true`, single arguments apply as their value,
  and multiple arguments apply as a list. Keep nested arrays, bytes and nulls
  intact while checking immutable identity and conflicting data.

## 3.3.2

- Expose one committed signal per immutable signal or command identity in
  query and update snapshots. Receipt and application markers describe the
  same signal. Preserve distinct signals, even with equal names and arguments,
  and refuse conflicting payloads for the same identity.

## 3.3.1

- Populate update handlers' `QueryContext` with the original workflow input
  and committed signals, matching the query snapshot. Preserve the separate
  update arguments and lossless Avro values. Reject malformed snapshot payloads
  before invoking the handler.

## 3.3.0

- Add `Worker::declare_workflow_signals` for names consumed through `wait_signal`
  and `signals`. Register their positional argument contracts alongside queries
  and updates so Server can admit those signals for new workflow runs.
- Sort and deduplicate declarations, reject invalid names and unknown workflow
  types, and allow an explicit empty declaration. Existing runs retain the
  declarations captured when they started.

## 3.2.2

- Register complete query and update argument contracts for JSON and lossless
  Avro handlers. Server can admit commands for new Rust workflow runs using
  the handlers' positional argument vectors.
- Keep unsupported update validators refused and preserve explicitly supplied
  low-level registration metadata. Existing runs retain their original declarations.

## 3.2.1

- Add `Worker::recover_transient_outages(true)` for long-running service workers.
  Retryable poll and worker-heartbeat failures keep retrying with capped backoff
  and the original poll request identity. Shutdown interrupts retry waits.
- Preserve bounded retries by default and for `run_once`. Disabling ordinary
  retries still takes precedence. Authentication, protocol, codec, handler and
  task settlement failures remain errors.

## 3.2.0

- Add typed worker-session options and shared create, renew and close handles.
  Enable sessions explicitly with `Worker::worker_sessions(true)` and route
  remote activities through a session. Declare resource requirements and bound
  worker/session activity capacity.
- Supervise async callbacks against their holder lease and original absolute
  TTL without requiring application heartbeats. Rebuild process-local resources
  after holder loss and reject changed session routing during cold replay.
- Close held sessions before worker deregistration. Dropped failed or uncreated
  handles release their local registry slot. Committed results replay without
  rebuilding resources or rerunning activities. Sticky execution stays unsupported.
- Use Server 2.5.1 / Native 2.4.1 for original TTL preservation and session history.

## 3.1.0

- Add explicit inline local activity execution with typed and lossless Avro
  results, workflow-task lease renewal, bounded retry and heartbeat reports,
  timeouts, external payloads and cold replay. Enable it explicitly on an
  ordinary Worker. Qualified against published Server 2.5.0 / Native 2.4.0.
- Stop a pending local callback on worker shutdown and reclaim unfinished work
  on a replacement. Keep fresh and replayed failure categories and attempts aligned.
- Reject local activity history replayed as remote, including top-level and
  legacy markers without an option snapshot. Reject conflicting execution modes.

## 3.0.0

- Add cooperative whole-run cancellation with immutable request metadata,
  lineage, deterministic cleanup time helpers and the original bounded deadline.
- Add explicit Activity and Child TryCancel, WaitCancellationCompleted and
  Abandon policies, and cooperative RequestCancellation on parent closure.
- Supervise opted-in async Activity callbacks independently of application
  heartbeats, acknowledge their stop and reject stale publication. Resume
  shielded durable cleanup from the original delivery boundary after worker loss.
- Keep cooperation opt-in and ordinary worker protocol 1.19. Independently
  cancellable scopes remain a disabled source preview. Portable local activities,
  worker sessions and sticky execution remain unsupported by this Rust profile.
- This major release adds public cancellation fields and enum variants. Follow
  the [v3 migration guide](https://github.com/durable-workflow/sdk-rust/blob/6.16.0/docs/migrating-to-v3.md)
  when updating struct literals and exhaustive matches. The wire protocol remains
  compatible with older same-major workers on a supporting Server.

## 2.1.5

- Allow the ordinary Worker to append and close workflow streams when Server
  supplies a durable task ID without a separate workflow command ID. Prefer an
  explicit command ID when available. Recorded stream effects still replay
  without producing duplicate output.

## 2.1.4

- Keep fresh installations compatible with Rust 1.86 by selecting uuid 1.26.1.
  The newer uuid 1.27 requires Rust 1.89.

## 2.1.3

- Replay condition reopens inside parallel and keyed selection groups using
  their recorded authored identity. Keep changed definitions, paths and
  unproven predecessors invalid.
- Wait for a selected condition's canonical winner without reopening a true
  predicate. Resolve the winner and operation handles through the latest
  physical wait, including typed timeout results after acknowledgement.
- Keep ordinary worker protocol 1.19. The grouped reopen Server correction is
  provided by Workflow 2.3.2. Cooperative cancellation remains separately gated.

## 2.1.2

- Request bounded workflow history pages in Rust worker polls. The client
  follows page tokens and returns complete histories without requiring an
  unbounded Server poll response.

## 2.1.1

- Keep managed activity and workflow workers retrying the same fenced completion
  after an identity-matching, retryable Server `backend_unavailable` response.
  Preserve the serialized result without re-executing the handler, and stop the
  wait promptly on shutdown. Mismatched responses and terminal rejections stay
  authoritative.

## 2.1.0

- Add failed-run redrive to the Rust client and workflow handle. A worker can
  register source identity so a successor run can reuse the completed prefix
  and retry the failed boundary when the Server supports redrive.

## 2.0.7

- Keep managed workers polling and heartbeating through Server's explicit
  retryable `backend_unavailable` response, even after the ordinary retry
  budget. Preserve the original poll request, bound backoff, and interrupt the
  wait on shutdown. Authentication, malformed responses, and unrelated worker
  errors remain terminal.

## 2.0.6

- Keep fresh installs compatible with Rust 1.86 by constraining the transitive
  yoke-derive dependency to its compatible release. Consumer builds do not
  inherit the SDK repository's Cargo.lock.

## 2.0.5

- On supporting Servers, retry a draining refusal for a completion payload
  with its exact activity, workflow, or query lease and immutable payload slot.
  Client uploads, unknown capabilities, and hard storage fences remain blocked.
- Preserve prepared completion bytes during late upload pressure without
  re-executing handlers. Existing retries remain interruptible; Server upload
  allowances, namespace quotas, and stale-lease errors remain authoritative.

## 2.0.4

- Upload large encoded payloads through the authenticated namespace runtime
  before sending client requests or worker commands. Discover runtime limits,
  externalize aggregate requests when necessary, and preserve exact Avro types.
- Verify upload references, keep discovery and responses bounded, and reuse
  existing worker storage-admission waits without re-executing handlers.
- Include a native runtime qualification for large typed input, activity and
  workflow results, query/signal recovery, maximum size and cold restart.

## 2.0.3

- Resolve Server-managed external payload references before decoding worker
  tasks, history, query/update results, and client workflow results. Large
  activity results can resume workflows without re-executing their activities.
- Fetch only from the authenticated runtime with the original namespace and
  credential role, verify size and SHA-256, and reject redirects or malformed
  references. Keep downloads bounded by a configurable per-response byte limit
  and leave application metadata untouched.

## 2.0.2

- Retry retryable storage-admission refusals in worker registration, polling,
  heartbeats, and acknowledgements while preserving the prepared request and
  already-computed handler result. Retries do not re-execute activities or
  queries or change task identities.
- Keep storage retries interruptible during shutdown. Client requests retain
  their existing error behavior; authentication and stale-lease failures remain
  terminal.

## 2.0.1

- Keep workflow, activity, and query pollers alive when Server applies typed
  long-poll capacity backpressure, honoring its bounded retry delay before the
  worker polls again.
- Accept full valid UTF-8 text values for typed string, keyword, and keyword
  list search attributes while retaining structural and encoded-size limits.

## 2.0.0

- Publish the stable Rust SDK qualified against the immutable Server `2.0.0`
  artifact.

## 2.0.0-rc.39

- Qualify this prerelease against the immutable Server `2.0.0-rc.68` artifact
  exactly.

## 2.0.0-rc.38

- Qualify this prerelease against the immutable Server `2.0.0-rc.57` artifact
  exactly.

## 2.0.0-rc.37

- Qualify this prerelease against the immutable Server `2.0.0-rc.56` artifact
  exactly.

## 2.0.0-rc.36

- Qualify this prerelease against the final Server `2.0.0-rc.55` artifact
  exactly.

## 2.0.0-rc.35

- Explicitly refuse local activities, worker sessions, and sticky execution in
  the worker capability manifest until the Rust runtime implements those
  protocol 1.18 contracts.
- Add persisted first-completion selection across activities, child workflows,
  durable timers, signal waits, condition waits, and nested parallel groups.
  Server commits one stable keyed winner while non-winning operations continue
  and remain available for later awaiting or explicit cancellation.
- Replay the committed winner independently of later terminal-history order and
  preserve typed results and failures across cold worker replacement.
- Advance the worker protocol to `1.19` and advertise durable selection during
  high-level worker registration.
- Qualify this prerelease against the synchronized Server `2.0.0-rc.51`
  artifact exactly.

## 2.0.0-rc.34

- Require the current release entry to be present in the source commit before
  tagging or generated-reference deployment can authorize it.
- Verify the packaged release entry and VCS identity before publication, then
  verify the downloaded registry archive against the authorized package.
- Restore `apache-avro` as the authoritative outbound datum encoder while
  retaining canonical string-map order, the fixed single-object frame, typed
  value identity, and the existing cross-language protocol bytes.
- Preserve one-to-one authored condition-wait occurrences with an explicit
  deterministic identity. Adjacent waits at the same call site now replay
  independently, while signal- and update-driven physical re-evaluations keep
  the identity of their open wait and continue to replay as one occurrence.
- Require Server `>=2.0.0-rc.50,<2.0.0`, the first release line that preserves
  condition-wait occurrence identity throughout open, terminal, and timeout
  history.
- Advance the worker protocol to `1.17` and advertise condition-wait occurrence
  identity, memo upserts, and typed search attributes explicitly from
  high-level worker registration.
- Add `WorkflowContext::message_stream` for ordered bounded consumption of
  named repeated input. Runtime-owned cursor and wait metadata survives replay,
  worker replacement, server restart, duplicates, and continue-as-new while
  preserving exact Avro payload values.

## 2.0.0-rc.33

- Added `WorkflowContext::upsert_memo` with bounded canonical Avro map patches,
  `MemoUpserted` replay identity, opaque payload-envelope transport, and a
  fail-closed runtime capability check before worker-task completion. Replay
  identity compares double bit patterns, including the sign of zero.
- Add Serde-typed workflow, replayed-workflow, and activity handler adapters
  over the fixed Avro Value protocol, with typed activity calls and workflow
  results.
- Add typed run-scoped Workflow Stream list, describe, resumable subscribe,
  append, close, and errored lifecycle operations, including replay-stable
  workflow-command authoring identity and opaque external payload references.
- Add deterministic `WorkflowContext::parallel` / `join` composition for
  nested activity, child-workflow, timer, and mixed groups. Results retain the
  input shape and order; typed partial failures retain member paths, shared
  protocol metadata, causes, and completed siblings across restart and replay.
- Add `WorkflowContext::saga` with deterministic reverse-order activity
  compensation after failure or cooperative cancellation. Compensation
  failures preserve both the initiating and compensation errors.
- Preserve canonical declared search-attribute types in worker commands and
  replay identity, including deterministic same-value type mismatch detection
  and value-only compatibility for legacy history without type metadata.
  Require Server `>=2.0.0-rc.47,<2.0.0`, the first release line that supports
  worker protocol `1.16`.
- Add deterministic durable condition waits with typed satisfied/timed-out
  results, signal/update re-evaluation, timeout preservation, and definition
  drift detection across replay and restarts.
- Add validated typed workflow search-attribute updates on the public worker
  protocol and consume their committed mutations during replay.
- Ship a standalone, task-oriented condition and operator-metadata example in
  the generated Rust guidance.

## 2.0.0-rc.32

- Require an explicit string `payload_codec="avro"` on polled workflow,
  activity, and query tasks. Missing, null, and non-string declarations now
  produce a controlled `unsupported_payload_codec` task failure before handler
  execution.

## 2.0.0-rc.31

- Reject non-Avro and malformed payload envelopes across workflow, activity,
  query, replay, and outbound command boundaries before handlers or transport
  shortcuts can produce unrelated outcomes.
- Require centrally approved immutable GitHub Action commits before target
  branch qualification can pass.
- Keep dependency resolution compatible with the declared Rust 1.86 minimum.
- Align the crate README and generated API reference with the general-first
  install, local Server, API reference, and SDK-guide journey. Keep Cloud
  discoverable as a secondary limited early-access deployment path.
- Qualify the documentation hierarchy in source, generated rustdoc, and the
  packaged crate without binding the checks to Markdown prose or layout.

## 2.0.0-rc.30

- Remove the JSON payload-codecs feature and make the fixed typed Avro Value
  schema with single-object framing the only public payload codec.
- Reject JSON-tagged and unknown payload envelopes without transcoding or
  codec inference, qualified against Server `2.0.0-rc.32`.
- Replace exact prerelease pins and Cloud-first documentation with account-free
  Rust SDK onboarding through the public qualified versionless installer;
  Cloud remains available as a clearly labeled limited early-access path.

## 2.0.0-rc.12

- Add the initial task-oriented Rust documentation landing page and generated
  API reference navigation. The current general-first hierarchy is described
  in the `2.0.0-rc.31` entry.
- Let the released `hello_world` example accept separate client and worker
  credentials for one namespace-scoped Cloud runtime URL.
- Retain the qualified Server baseline at `2.0.0-rc.17` under the additive
  `>=2.0.0-rc.17,<2.0.0` compatibility range.

## 2.0.0-rc.11

- Reject unsupported update-validator declarations from the public low-level
  worker registration API before transport while preserving query and update
  handler contracts.
- Retain the qualified Server baseline at `2.0.0-rc.17` under the additive
  `>=2.0.0-rc.17,<2.0.0` compatibility range.

## 2.0.0-rc.10

- Declare the absence of an update-validator authoring surface in registered
  workflow contracts so Server discovery does not infer validator parity.
- Preserve the additive `>=2.0.0-rc.17,<2.0.0` protocol compatibility range.

## 2.0.0-rc.9

- Correct every shipped example to pass a Server origin or path-prefixed Cloud
  runtime URL without the SDK-owned `/api` suffix.
- Qualify the base-URL contract across all example sources and their rendered
  Rust documentation before publication.

## 2.0.0-rc.8

- Gracefully deregister successful worker registrations after all managed
  pollers have joined, while preserving both work-processing and cleanup errors.
- Add the typed worker-plane deregistration client operation and keep it
  separate from operator worker management.
- Enforce least-privilege token selection between worker, control, and shared
  credentials.
- Support Server `>=2.0.0-rc.17,<2.0.0` under the advertised protocol contract.
