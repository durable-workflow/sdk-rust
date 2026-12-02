# Additive replay clock: Rust source cohorts

This source checkpoint implements `WorkflowContext::replay_now()` and
`QueryContext::replay_now()` toward [the cross-SDK replay-clock feature](https://github.com/durable-workflow/.github/issues/215).
It does not qualify a published package or close that feature. Existing APIs,
UUID decisions, command/history shapes and the cancellation budget clock are
unchanged. Business decisions adopt the new accessor through ordinary workflow
versioning.

The accessor returns a recorded `jiff::Timestamp` (re-exported as
`durable_workflow::jiff`; 4.x returned `chrono::DateTime<Utc>`), or
`Error::ReplayClockUnavailable` when the current invocation has no supported,
validated time authority. It never substitutes wall time, a future history row,
a maximum over all events, a task ID or an observation timestamp. Sequential
consumption selects the matched event's time, including its precision; it does
not enforce monotonically increasing timestamps. Use stream/outbox/workflow
counter identity to order emitted events.

| Boundary | Authority in this cohort | Availability |
| --- | --- | --- |
| Redrive entry | Unique `WorkflowStarted` with `recovery_kind=redrive` and valid `replayed_started_at` | Recorded original start |
| Ordinary entry | The workflow task's `replay_clock` carrier (`WorkerReplayClock` v1, Server 3.6.0+): `schema` `durable-workflow.worker-replay-clock/v1`, `workflow_run_id` equal to the task's run, strict `started_at` (`YYYY-MM-DDTHH:MM:SS.ffffffZ`) and a `source` that matches the history's start kind (`run_started_at` for an ordinary, continued or child run; `redrive_replayed_started_at` for a redrive successor) | The carrier's `started_at`, identical on every lease of the run. A missing, invalid or mismatched carrier keeps entry unavailable, even if the start history row has an insertion timestamp. A redrive anchor proved from history is kept |
| Scalar remote activity | Existing validated command sequence/type/result correlation, then the selected terminal event | Selected recorded time; successful redrive reuse retains `reused_recorded_at`; the existing Core failure branch uses its event time |
| Scalar plain timer | Existing validated `TimerScheduled`/`TimerFired` pair, exact sequence/ID/delay | Matched fire time, with recorded reuse provenance |
| Scalar child result | One schedule, optional start and unique parent `ChildRunCompleted` / `ChildRunFailed` / `ChildRunCancelled` / `ChildRunTerminated`, with matching nonempty child call, instance, run and type identities | Parent resolution event time for both send and throw; child `closed_at` and `reused_recorded_at` are not this branch's clock authority |
| Scalar signal delivery | A `wait_signal()` that returns a delivery: the task's own signal, or a replayed `SignalWaitOpened`/`SignalApplied` with the persisted value consumed | Unchanged: the value readable just before the wait, including unavailable and the entry-attestation state. `SignalApplied` time is never read; snapshot queries keep their existing rule |
| Scalar satisfied condition | Any satisfied result: an immediately true predicate, live re-evaluation of an opened wait, a recorded `ConditionWaitSatisfied` (including ordered-input resolutions), or a reopen chain that ends satisfied | Unchanged: the value readable just before the wait, including unavailable and the entry-attestation state. `ConditionWaitSatisfied` time is never read |
| Scalar satisfied condition with a resolution clock (.github#525) | On the first execution, a confirmed opted-in wait whose task offered a candidate bound to that physical wait. On replay, a `ConditionWaitSatisfied` that carries `condition_wait_resolution_clock` | The `resolved_at` instant when the evidence is valid (see below). Invalid evidence is unavailable. An absent field keeps the row above |
| Scalar condition timeout with Core resolution | One canonical wait, its exact ordered condition-timeout schedule/fire pair as below, and a `ConditionWaitTimedOut` with matching identity, explicit counter and timeout definition | The fire's `recorded_at` when the resolution's time is exactly equal; otherwise unchanged. An ordered-input timeout is unchanged. Without timer evidence it is unavailable |
| Persisted remote Activity all group | Exact authored group/path and each consumed member lifecycle/type/sequence/execution identity | Canonical v1 millisecond aggregate on success, full chosen precision; exact agreed failure at v1 millisecond precision |
| Persisted scalar condition timeout without explicit resolution | One canonical wait and its exact ordered schedule/fire pair, with a complete wait definition, matching wait ID/counters/timer ID/delay on the timer rows and a unique physical timer | Executor uses the fired event’s own `recorded_at`, on the first execution and on replay; Core query has no corresponding resolution authority |
| Persisted plain Timer all group | Exact authored paths/counters and one matching schedule/fire per member, with unique physical timer IDs | Canonical v1 consumed-group millisecond fold, first descriptor on ties, full selected event precision; no grouped query authority |
| Persisted Child all group | Exact authored paths/counters, one parent schedule, optional start and at most one resolution per canonical child call | Parent resolution `recorded_at` or represented `created_at`, using the same canonical v1 success/failure fold; distinct calls may reuse one child run |
| Persisted mixed all group | Exact authored paths spanning remote Activity, plain Timer or Child members, with the same lifecycle and identity checks for each kind | One canonical v1 fold in authored order across those consumed members |
| Snapshot query | Immutable inspected prefix whose final boundary has the same validated activity/timer/child/signal/condition correlation, or explicit redrive start | Repeated reads of that prefix are equal; unknown/invalid final boundary is unavailable |
| Replayed-instance query | Clock of the actual reconstructed workflow prefix | Same scalar and validated selection rules. The grouped executor aggregate is unavailable |
| Direct update handler | Unique committed `UpdateAccepted` correlated to the handler's update ID | That event's validated time; missing/ambiguous acceptance is unavailable |
| Executor condition predicate | Current executor exposes a full signal/update view without retaining the exact triggering consumed prefix | Unavailable inside the predicate; enclosing workflow scope is restored on return/error |
| Inline side effect/version/memo/search/local result | User code can resume before its event is persisted | Unavailable on first execution and the corresponding cold path in this cohort; no implicit marker/yield/fence |
| Durable selection | The validated winner's unique `SelectionResolved` marker, ordered after the referenced terminal event | The marker's recorded time, including its precision. Later completions of other members leave repeated reads unchanged |
| Signal timeout result, other grouped results, selection-handle awaits, Nexus or cancellation callback | Their dedicated clock algorithms are outside this cohort | Explicitly unavailable; existing execution/cancellation behavior remains intact |

The mutable workflow clock is bound only during handler construction and each
future poll. A separate execution-local guard restores its predecessor on
return/error; one workflow cannot read another workflow's active clock. Query
and update contexts own an immutable engine-correlated value, with no shared
ambient mutable state. Clock reads append no commands/history.

Ordinary entry reads Server's additive task carrier
([`docs/contracts/worker-replay-entry-clock.md`](https://github.com/durable-workflow/server/blob/main/docs/contracts/worker-replay-entry-clock.md),
server#1156). History insertion, dispatch and lease times are never substituted:
native start and history insertion sample time separately. The worker reads the
carrier from the polled wire task beside the public `WorkflowTask` model, whose
4.x struct literals are unchanged, so a `WorkflowTask` built or executed directly
without a poll keeps entry unavailable. A v1 carrier has exactly the four keys
`schema`, `workflow_run_id`, `started_at` and `source`; an extra key, a
non-string field, or a `replayed_started_at` recorded on a start event that
differs from `started_at` makes it absent. Step times always come from history;
only the entry value comes from the carrier.

A replayed-instance query, and a replayed update validator, rebuilds the
workflow body with its own query or validation task's `replay_clock`
attestation. Server 3.30.0 and later (server#1338) always send that key
on query and update-validation tasks: the v1 object when the start is
provable, explicit `null` when it is not. An object is validated and used as
on a workflow task. `null`, or an object this SDK refuses for its own shape,
schema, time or source (as it refused the same object on the run's workflow
tasks), keeps entry unavailable. A valid object that names a different run
than the task, or a task without a run, is treated like an absent key. When
the key is absent (an older Server) and the rebuilt body reads `replay_now()`
while the clock still holds its entry value (no boundary consumed, inline or
durable; an empty group consumes none and keeps it), without a history-proved
redrive anchor, the query fails with `query_workflow_state_unavailable`
whatever the body did with the unavailable result. A tolerant body would otherwise answer from state its workflow task
never computed. A replayed query handler's own `replay_now()` reads that
rebuilt prefix. Rust update tasks run the update handler against history
without rebuilding the body, and their handler time remains the committed
`UpdateAccepted` time. Offline replay takes the carrier with
`WorkflowHistory::replay_clock(carrier)`, which refuses an invalid carrier or
one for another run. `WorkflowHistory::export()` does not include it, and the
offline `WorkflowEnvironment::run_workflow` supplies none, so entry stays
unavailable there. An unhandled `Error::ReplayClockUnavailable` fails the
workflow like any other error.

An advancing time immediately after a newly authored inline marker/local result
also needs an explicitly selected opt-in persistence/resume boundary. It cannot
be manufactured from the existing same-pass result. Core/Server own that
producer boundary; SDK work remains for the other already-persisted operation
families and exact predicate-prefix retention. These are distinct from the
private operating-clock work in Rust #191/#192.

Focused source controls exercise the actual Rust context, future, query/update
and predicate paths; advancing deadline/elapsed calculations; unchanged-prefix
reads; cold replay; backward/equal/precise times; redrive provenance; future-row
isolation; concurrent/nested/error scope restoration; unavailable inputs and
first-pass/cold marker handling. A retained published PHP activity history is
also consumed as source evidence, without inventing its ordinary start anchor.
Normal current-head checks remain required. Published cross-SDK conformance,
producer implementation/adoption, release and guide/localized delivery remain
separate work on the owning issue.

The scalar child cohort follows Core's persisted branches at
[`4b2cdc55` `WorkflowExecutor::resumeChildResolution`](https://github.com/durable-workflow/workflow/blob/4b2cdc5507120d9c213b0b02a85738bec96c574a/src/V2/Support/WorkflowExecutor.php#L1638)
and the corresponding `QueryStateReplayer` branch. Both completion and failure
resume at the selected parent resolution event's own `recorded_at`. Unlike the
successful activity/timer reuse path, they do not select `reused_recorded_at`.
The child row's `closed_at` is not a substitute. Rust consumes the existing
validated scalar command before advancing this clock. Identical duplicate
terminal payloads, missing/conflicting lifecycle identities, changing-run
retry/continuation lineage, out-of-order lifecycle or invalid/missing time keep
business time unavailable without changing legacy result/failure behavior.
A schedule without a resolution stays pending and does not advance time.

Focused child controls exercise actual calls and caught terminal failures,
unchanged-prefix and cold replay, backward/precise times, future-row isolation,
identity/time refusals, snapshot/reconstructed query prefixes and interleaved
poll/error scope restoration. The separate child corpus consumer runs unchanged
against base and candidate production code, retaining an exact behavioral
negative rather than a compilation failure.

Scalar signal deliveries follow the cross-SDK decision in
[.github#215](https://github.com/durable-workflow/.github/issues/215), as
satisfied condition waits do. For an external worker, the Server appends
`SignalApplied` when the resuming workflow task completes, after the code
following `wait_signal()` has run, so a first execution cannot read that time.
Rust therefore leaves the clock unchanged when a scalar signal wait returns a
delivery: one that arrived with the current task, or a replayed recorded
`SignalApplied`, including timed waits whose timeout timer was cancelled. The
read after the wait equals the read just before it. An unavailable value stays
unavailable, and an unattested entry stays unattested for query rebuilds.
Grouped signal waits keep their unavailable clock. The cancellation budget
clock advances exactly as before.

A visible `SignalReceived` is not application, and an unconsumed future row
does not move the clock. Snapshot queries keep their existing rule: the final
inspected boundary of a validated open/apply pair (with a configured timeout's
exact schedule/cancel pair) reads its `SignalApplied` time, preserving valid
`reused_recorded_at` as Core signal resume does. Rust's `wait_signal()` authors
no timeout, so a signal-wait timeout never resolves a Rust wait; a timeout-only
history stays pending. No new observation envelope, event, wire field, marker,
RPC or inline persistence fence is introduced.

Scalar condition results follow the cross-SDK decision in
[.github#215](https://github.com/durable-workflow/.github/issues/215). For an
external worker, the Server records `ConditionWaitSatisfied`, and an
ordered-input `ConditionWaitTimedOut`, only when the resuming workflow task
completes. Workflow code after the wait runs before that time exists, so the
first execution cannot read it. Rust therefore leaves the clock unchanged when a
scalar wait returns satisfied: through an already true predicate, through live
re-evaluation of an opened wait, through a recorded `ConditionWaitSatisfied`,
or through a reopen chain that ends satisfied. The read after the wait equals the
read just before it. An unavailable value stays unavailable, and an unattested
entry stays unattested for query rebuilds.

### Condition wait resolution clock

[server#1424](https://github.com/durable-workflow/server/issues/1424) lets the
Server fix a resolution instant before workflow code runs
([.github#525](https://github.com/durable-workflow/.github/issues/525)). The
worker registers `condition_wait_resolution_clock`. On a workflow task with
`condition_wait_resolution_clock_authoring: true`, a new root condition wait
outside a cancellation scope and outside a parallel group or selection opens
with `condition_wait_resolution_clock_policy: "task_start_v1"`. A reopen of the
same occurrence keeps the policy recorded on its opening, whatever the current
lease allows.

The first task that runs past a satisfied opted-in, non-ordered wait confirms
it, whatever resumed the run: a signal, a timer, an update or an activity
result (server#1424 rules 2-4). On an authoring lease, when the latest
physical opening of the recorded wait has a true predicate, the completion
sends that opening's `condition_wait_id` as
`condition_wait_resolution_clock_wait_id`. It is sent even when the task
offered no candidate, so the Server can record the satisfaction. If the task's
`condition_wait_resolution_clock_wait_id` names the same wait, the read after
the wait is the task's `condition_wait_resolution_clock` instant. Otherwise the
previous value is kept.

A wait is never confirmed late. A wait has already passed when it completes
while replaying only the history that earlier workflow tasks committed. That
history runs through the latest completion written by another workflow task,
identified by its events' `workflow_task_id`. Before it runs the workflow, an
authoring claim with an open marked wait that an earlier task did not open
replays that prefix once and records each such wait that completes there. That
task ran its continuation and read the previous value, so the worker keeps that
value and sends no confirmation. A wait completed only by this task's new
events is confirmed, even when another branch's later steps are already
recorded, as with two concurrent waits. The probe must reproduce committed
work. If it would author anything other than a reopen of a recorded
occurrence, it saw history no earlier task ran on, and no wait counts as
passed. Work that the same claim committed after confirming in an earlier
replay pass still counts as that claim's own continuation.

A confirming task with no new command sends the confirmation with an empty
command list (rule 1). Workflow Core records it. A Server that has not yet
adopted rule 6 refuses the empty completion with 422 `validation_failed` and
`errors.commands`. The worker then reports the typed waiting-for-history
failure, as for any empty decision, and keeps polling. A confirming task with
no command before a mid-claim boundary sends the bare confirmation first:
a cancellation scope opening or delivery, or a cancellation delivery. The
follow-up claim replays the settled wait before it reaches that boundary. A
false wake reopens the same occurrence without confirmation. Any other
`condition_wait_resolution_clock_*` refusal of a completion concerns only that
task. The worker logs it, abandons the claim and keeps polling. Without confirmation, the Server refuses `complete_workflow`,
`continue_as_new` and every other advancing command, but accepts a terminal
`fail_workflow` that records no satisfaction. A receipt-ordered wait sends no
confirmation. Its `resolve_condition_wait` with `satisfied: true` is the
decision, and a candidate bound to it is read the same way.

On replay, a `ConditionWaitSatisfied` without the field keeps the previous
value, so older histories replay as before. When the field is present, it is
valid evidence only if all of these hold, as in Workflow Core:

- It is an object with `schema`
  `durable-workflow.condition-wait-resolution-clock/v1`.
- Its `resolved_at` is exactly the UTC microsecond spelling of its instant
  (`YYYY-MM-DDTHH:MM:SS.ffffffZ`), parsed with the SDK's wire-time parser.
- The sequence has exactly one `ConditionWaitOpened` and one settlement.
- The opening and the resolution name the same nonempty `condition_wait_id`.
- Both have integer history sequences, with the opening's first.
- Neither carries redrive reuse provenance.
- An ordered-input opening also carries the policy.
- The instant is not earlier than the opening's recorded time.

Anything else, including `null`, makes portable time unavailable from that
point. The first execution applies the same checks to its candidate, so it
reads what replay will read. Snapshot queries keep their existing rule.

A non-ordered timeout reads the unique correlated `condition_timeout`
`TimerFired` of the wait's final physical open, as described below. That fire
precedes the resuming task, so the first execution and every replay read the
same row. When Core also records `ConditionWaitTimedOut` for that wait, its
identity, counter and timeout definition must match. Its time is used only when
it is exactly equal to the fire; a different instant leaves the clock unchanged.
Ordered-input timeouts (`condition_wait_input_order` of
`durable_receipt_order`) and authored zero-timeout waits that resolve without
history also leave it unchanged. A timeout without its timer evidence, or with
duplicate, mis-correlated or invalidly timed evidence, is unavailable. Only the
logical wait's final consumed result moves the clock; an orphaned earlier timeout
in a reopen chain does not. Snapshot queries keep their existing rule, which
reads the final consumed resolution event.

Grouped conditions and their dedicated prefix algorithms remain outside this
scalar cohort. Canonical Rust occurrence fields are existing parser authority;
this source adds no occurrence field or producer representation to Core.

Persisted parallel Activity `all` follows [Core's descriptor aggregation](https://github.com/durable-workflow/workflow/blob/ce24207ef86856e64f97b939c9aeef9d1fb387c8/src/V2/Support/WorkflowExecutor.php#L1916)
and [the accepted cross-SDK decision](https://github.com/durable-workflow/.github/issues/215#issuecomment-6677422213).
Only consumed members of that authored group participate. Each needs a unique
ordered schedule/terminal lifecycle, explicit numeric counter, exact type,
execution identity and complete matching group path. Nested all-activity paths
retain authored descriptor order. Duplicate or ambiguous evidence preserves
legacy results but cannot supply time.

Success folds members in that order, comparing canonical v1 milliseconds and replacing
only on a strictly greater value. The first descriptor wins an equal-millisecond
tie, retaining its full recorded microsecond precision. Each consumed success
must have represented `recorded_at` or Core's actual `created_at` fallback.
Scalar redrive reuse timestamps, a later stream row, unconsumed groups and an
unrepresented activity row never supply authority. Empty groups add no boundary;
pending groups and other operation families have no aggregate clock here.

Failure preserves Rust's existing lowest-member exception. Time is available
only when that member also wins the canonical v1 earliest-millisecond/member-index rule;
it is reconstructed with canonical v1 millisecond precision. Conflicting multifailure
selection remains the [OPEN compatibility/versioning proposal](https://github.com/durable-workflow/.github/issues/215#issuecomment-6677866585),
without rewriting legacy outcomes. Grouped snapshot and reconstructed-query time
remain unavailable: Core's successful query group-send supplies no aggregate.
A later consumed supported scalar boundary can establish query time again.

Mixed `all` groups collect the qualified Activity, Timer and Child members
in one authored sequence. Each sequence must have a single kind and each
recorded member must match the group's complete path. Equal identity strings
in different kinds belong to distinct identity domains. The same millisecond
selection applies across the group.

The measured reference in `tests/fixtures/replay-clock-carbon-reference.json`
uses PHP 8.4.27 and Carbon 3.15.1 at `ce0e5636`. Its
`Timestamp.php` SHA-256 is `57b2a235656f8edad7c333087a64e45491adaaf1b01ac9c40e53185b73db356d`.
These are attributed legacy PHP 8.4/Carbon measurements, not a portable numeric
contract. The same Carbon version can produce different rounding results under
other PHP runtimes. Their original inputs and outputs remain unchanged.
The separately labeled `tests/fixtures/replay-clock-canonical-v1.json` defines
the new accessor's exact integer rule. Historical source qualifications are
retained with their stated scope; they are not universal Core parity evidence.

The persisted fired-only condition-timeout cohort follows Core
[`resumeTimedOutCondition`](https://github.com/durable-workflow/workflow/blob/ce24207ef86856e64f97b939c9aeef9d1fb387c8/src/V2/Support/WorkflowExecutor.php#L895).
It consumes the selected `TimerFired.recorded_at`, including its precision.
The native producer already carries the matching physical/logical wait,
key/fingerprint, timer ID/kind, command sequence and delay through
[`wait_fields`](https://github.com/durable-workflow/server/blob/fadf8729265e077f280c8f71a87c06d8f73a682e/rust/src/runtime/wait_timeouts.rs#L38)
and the scheduled/fired history. It intentionally need not append a
`ConditionWaitTimedOut` event. This source change adds no field or producer.

One ordered open/schedule/fire with matching wait ID, command counter, timer
ID/kind and delay is required. Timer rows need not repeat the wait's key,
fingerprint or occurrence; a definition field a timer row does carry must match.
A cancelled, aliased, duplicate, reordered, superseded or otherwise ambiguous
physical wait cannot provide time. A logical reopen uses the final actually
consumed physical wait; an old orphan timeout cannot supply a pending reopen's
clock. Indexing reads identities once, and accessors only read the consumed
boundary. Payload `fired_at`, deadline, reuse, insertion aliases and an
unrepresented timer-row fallback do not replace the selected `recorded_at`.
Only an event without `recorded_at` reads `timestamp`, the public history API's
name for the same recorded time.
Missing or invalid time is unavailable while legacy results remain unchanged.

This fired-only authority is executor-specific. Current Core query replay stops
without an explicit condition resolution, so snapshot and reconstructed-query
clocks remain unavailable on this shape, including inside the reconstructed
workflow. Existing explicit persisted condition-resolution query behavior is
preserved. Grouped conditions, predicate-trigger retention and the separate PHP
occurrence-carrier gap remain open, as do published/native conformance and
release adoption. The corpus fixture is synthetic source evidence shaped from
the immutable writer, not a claim that a native experiment ran.

Persisted plain Timer `all` follows Core
[`dispatchParallelTimer`](https://github.com/durable-workflow/workflow/blob/ce24207ef86856e64f97b939c9aeef9d1fb387c8/src/V2/Support/WorkflowExecutor.php#L2007).
Each authored descriptor needs one ordered schedule/fire, matching nonempty timer
ID, numeric command counters, delay and complete group path. Internal or unknown
timer kinds, cancellation, duplicates, aliases or unsupported time evidence do
not supply an aggregate. Nested all-timer paths preserve descriptor order.

The fold uses the same canonical v1 integer comparator as Activity groups. It selects
only consumed group members, keeps the first descriptor on a rounded-ms tie,
and returns that member's full represented precision. Raw `recorded_at` or Core's
represented `created_at` fallback supplies time; scalar reuse helpers and payload
fired/deadline timestamps do not. Pending/empty behavior and grouped query
unavailability retain the existing rules. Mixed groups and other group families
remain outside this bounded source mapping. No marker, wire or producer change
is introduced, and no installed/native or published conformance is inferred.

The unreleased accessor's [canonical v1 numeric decision](https://github.com/durable-workflow/.github/issues/215#issuecomment-6679568700)
uses an authoritative instant's exact signed UTC microsecond count `U`:
`M = sign(U) * ((abs(U) + 500) div 1000)`. All operations are checked integers;
there is no float conversion or runtime `round()`. A half millisecond rounds
away from zero on both sides of the epoch. Unsupported precision or overflow
is unavailable. This removes the earlier source implementation's float-range
restriction for valid representable instants, without changing scalar event
times or rewriting legacy group results, selected errors, cancellation or history.

Success still compares only validated consumed authored members, preserves the
first member on an equal `M`, and returns that member's original full-precision
instant. Qualified failure reconstruction uses the selected integer `M` only
when it agrees with the unchanged legacy winner. The multi-failure policy gap
remains OPEN. The canonical table covers signed boundaries, offsets and large
representable dates; a new real worker fixture independently contrasts the old
source's unavailable large epochs against the exact v1 result.

Core remains the identity/boundary/order reference. Existing Core legacy
`Workflow::now()` values are unchanged and are not claimed numerically equivalent
on every supported PHP runtime. A matching explicitly versioned additive-clock
source/context on Core and published cross-SDK conformance remain required.
Adoption uses ordinary workflow versioning. No automatic marker, run mutation,
new public API name, live wire advertisement or release is introduced here.


Persisted Child `all` uses [Core's parent-resolution branch](https://github.com/durable-workflow/workflow/blob/ce24207ef86856e64f97b939c9aeef9d1fb387c8/src/V2/Support/WorkflowExecutor.php#L2403).
Only the group actually consumed by the existing Rust parallel call participates.
The child call, instance, run and type identities must match throughout its ordered
schedule, optional start and unique resolution. Calls must be distinct within the
group; two calls may legitimately refer to the same reused child run. Pending
siblings supply no time. A pending group supplies no aggregate; an existing caught
group failure may use its agreed selected parent's resolution time.

The shared fold preserves canonical v1 integer rounding, authored descriptor order,
first-millisecond ties and full selected success precision. Failure still returns
Rust's legacy member and supplies time only when the canonical selector agrees.
Raw parent resolution time is used; child `closed_at`, scalar timestamp aliases,
redrive reuse payloads and future groups cannot substitute for it. Represented
`created_at` is the Core group branch's fallback when `recorded_at` is absent or
null, while a present invalid timestamp refuses. Missing identities, duplicate
resolutions, changed-run start chains and grouped query context remain unavailable.
Core's mutable child-row-only fallback has no corresponding authoritative SDK
history carrier; this source does not invent one. These source controls do not
close the separate versioned Core context or published conformance gaps.
