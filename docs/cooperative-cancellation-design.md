# Cooperative cancellation source design

This document describes the unfinished source candidate for shared cancellation
issue 136. Default worker protocol is 1.20. Cooperation requires an explicit
worker opt-in and a compatible Server and Native backend. The shared
specification and published mixed-language qualification remain pending.

## Recorded context

`WorkflowContext::cancellation_context()` returns the original immutable metadata
after committed authored cancellation delivery. Earlier workflow code receives
`None`. The existing `Error::CooperativeCancellationRequested` carries the same
snapshot in `request.context`. Poll and heartbeat observations do not supply
workflow-facing context, even when their transport object contains extra fields.

`CancellationContext::remaining()` returns a `Result<Duration>` from the accepted
cleanup deadline, bounded by the original global deadline, and the recorded
blocking boundary consumed by this workflow replay. A scoped child can have an
earlier authority ceiling.
Committed delivery starts the clock. Activity/child results, timer fires, signal
and condition resolutions advance it. Parallel groups use their consumed
members and exclude results later than the failure returned to workflow code.
Selection uses its committed winner marker, then the result or first cancellation
receipt of a handle that workflow code actually awaits. Synchronous side effects,
version markers, memo and search attributes preserve the same budget before and
after persistence. Recorded clock skew cannot increase the budget, microseconds
are preserved, and expiry returns zero.

The helper reads no host clock and cannot renew a deadline. Contexts restored
from portable metadata, ended or unrelated workflow replays, and missing or
invalid committed timestamps return an explicit error. A weak replay binding
does not keep workflow history alive. The Server independently enforces the
original deadline while a worker is suspended or absent.

`CancellationContext` and `CancellationLineage` expose read-only accessors.
Metadata includes local and root request IDs, root workflow instance and run IDs,
the immediate parent request ID, original reason, requester/source, root request
time, original deadline and ordered lineage. Requester fields are limited to
caller type, ID and label. Timestamp helpers return immutable UTC dates.
`to_value()` produces a detached portable snapshot.

## Timeout cleanup cause

This support is experimental. It is opt-in for each start and for each worker.

A run that opted in to deadline-triggered cleanup receives its timeout-cleanup
interruption as an ordinary cooperative cancellation request whose context has
the top-level `cause: "timeout"`. It arrives as
`Error::CooperativeCancellationRequested`, so cancellation handlers such as saga
compensation run for it unchanged, and the run still ends timed out.
`request.cause()` (and `CancellationContext::cause()`) is the discriminator:
`CancellationCause::Requested` for an ordinary request or
`CancellationCause::Timeout`. The cleanup deadline is the request's existing
`cleanup_deadline_at`; the timeout kind and work deadline are recorded on the
`WorkflowTimeoutCleanupStarted` event, not in the context. A context with any
other `cause` value is refused. The cause is never inherited: descendants
cancelled under the request, scoped or not, carry no `cause`, so they are
ordinary cancellations, even when a scoped child's origin root context carries
`cause: "timeout"`.

A worker with `.cooperative_cancellation(true)` advertises the
`timeout_cleanup` capability, version 1
([server#1201](https://github.com/durable-workflow/server/issues/1201)):
`capabilities` lists `timeout_cleanup` and `capability_manifest.timeout_cleanup`
is `{supported: true, minimum_protocol_version: "1.20", version: 1}`. The
Server admits a start with `timeout_cleanup_seconds` only on a task queue where
such a worker is live, and refuses it otherwise with
`timeout_cleanup_not_supported`. A worker without cooperative cancellation does
not advertise it, and `timeout_cleanup` cannot be added as a resource
capability. Admission depends only on the worker: native Server does not yet
advertise `timeout_cleanup` in its own capabilities.

The run always ends timed out. How workflow code finishes cleanup sets the
recorded cleanup outcome:

- Returning, or letting the delivered `Error::CooperativeCancellationRequested`
  escape (uncaught, returned unchanged, or returned by a saga whose
  compensations all succeeded), records `completed`. For the escaped
  interruption the worker adds `failure.interruption: "timeout_cleanup"` to its
  `fail_workflow` command. The marker is sent only when the error is the exact
  request and delivery this replay delivered, and that request is the run's
  own root timeout request. An error the application builds with other
  identity, an ordinary or explicit `cancellation` request, and a scoped or
  descendant cancellation are never marked.
- Returning any other error records `failed`, with the failure linked. This
  includes `Error::SagaCompensationFailed` and any error that wraps the
  interruption.
- Running past the cleanup deadline records `expired`.

A scoped child context preserves its complete immutable `scope_origin` alongside
the local run lineage. `ScopedCancellationContext::root_context()` retains the
original root deadline. Its scoped lineage records each run, instance, scope,
request identity and accepted authority ceiling, including intermediate scopes
in the same run. The child deadline can narrow that ceiling and never extend it.
Legacy version 1 snapshots remain readable. Version 2 parsing rejects altered
root metadata, substituted ancestry and widened budgets. This metadata support
does not advertise scoped execution while that source contract is unfinished.

A child keeps the root request time and cleanup budget even if its local request
is accepted later. Cold replay restores the object from canonical request history.
Explicit checks and shielded cleanup retain it. The parser validates local
request/run binding, cycles, budget and delivery snapshot equality. Older
cancellation histories without rich context keep their existing delivery behavior
with `context == None`.

## Child policies

`ChildWorkflowOptions` accepts `CancellationPolicy` through its builder for
ordinary, parallel and selected child calls.

```rust
ChildWorkflowOptions::new("python-workers")
    .cancellation_policy(CancellationPolicy::WaitCancellationCompleted)
    .parent_close_policy(ParentClosePolicy::RequestCancellation)
```

`TryCancel` requests child cleanup and delivers parent cancellation without
waiting. `WaitCancellationCompleted` parks the parent until the child reaches a
recorded terminal outcome, releasing its task claim for other work. `Abandon`
leaves the child independent and preserves the historical default. Parent
closure remains separate. `RequestCancellation` requests genuine cooperative
cleanup with the original lineage and budget. `RequestCancel` retains its
legacy terminal behavior.

Cold replay compares both policies, including cancellation delivery and groups.
Omitted historical fields preserve the `Abandon` defaults. Later events with
missing fields retain the scheduled snapshot. Invalid or conflicting policy
history fails explicitly. A worker without the cooperation opt-in refuses the
commands before completion with its identity and required protocol. Server also
checks the immutable task claim and installed backend.

## Remote Activity policies

`ActivityOptions::cancellation_policy()` accepts the same `CancellationPolicy`
enum for ordinary, parallel and selection Activity calls. Omission retains the
historical Try behavior and wire shape.

```rust
ActivityOptions::new()
    .cancellation_policy(CancellationPolicy::WaitCancellationCompleted)
```

Try requests cancellation and continues without waiting for the stop receipt.
Wait delays workflow delivery until the original remote attempt's callback drop
is durably acknowledged. Abandon leaves work independent after parent
cancellation. It requires a finite positive `schedule_to_close_timeout` and
keeps that original deadline as its total lifetime. It does not extend the
parent's cleanup budget.

The opted-in managed worker runs at most `max_concurrent_activity_tasks`
callbacks concurrently and joins all slots before deregistration. Reserve an
available activity slot for remote cleanup when independent Abandon work uses
the same worker. Workflow polling continues independently. Default protocol
1.19 workers retain their existing serial activity loop.

Explicit policies require cooperative worker opt-in, protocol 1.20 and a
compatible installed backend. Unsupported workers identify their operation,
identity and required protocol before submission. Server also checks the
original immutable claim. Replay compares the policy against canonical history
before ordinary/group/selection settlement or cancellation delivery. Later
events with missing fields retain the original policy. Invalid, conflicting
and changed history fails explicitly. Historical omission retains Try.

Connected Source cases include explicit Try/Wait callback drop without app
heartbeats, receipt ordering for Wait and stale-result refusal. Bounded Abandon
checks that the callback future survives parent closure, commits independent
completion under its original total timeout and cannot publish a second outcome
or reopen the parent. These tests supervise async callback futures. Detached
threads, processes and downstream effects need their own cooperation and fencing.

## Remote callback-stop receipts

The managed worker drops its activity callback future before reporting a stop.
Cloned `ActivityContext` values remain fenced. Only a canonical cancellation
observation on the original task, attempt and owner supplies the local request ID
for `Client::acknowledge_activity_cancellation()`. A lost lease, transport error,
shutdown or malformed observation does not supply a cooperative stop receipt.
Callbacks that never started are not reported as dropped.

The explicit protocol 1.20 receipt request has a five-second budget. It validates
the Server's original claim, request and history receipt. A failed acknowledgment
remains an error and cannot become a completion or a new cleanup budget. A
duplicate returns the original event. The report covers the managed callback
future. Detached threads, processes and downstream effects need their own
cooperating cancellation and fencing.

Connected source qualification builds the historical Laravel Server selected by
the exact `server_commit`. The checkout must contain its Dockerfile, Composer
files and Artisan before the build starts.
[Archived Laravel Server source](https://github.com/durable-workflow/server/tree/e52fea43a70b490598732e27fabaf275bc823e24)

An optional exact `native_commit` selects the read-only workflow source overlay
while the image retains its published Composer authority. The source lane verifies the
durable receipt for callbacks with and without application heartbeats,
duplicates, the original deadline and stale result refusal. Actions retains all
three source identities and scenario history. This does not qualify a published
Native image or package.

## Rust API release boundary

The candidate adds a variant to the existing exhaustive `ParentClosePolicy`
enum and fields to the public `ChildWorkflowOptions` and `ActivityOptions`
structs. It also adds a total-lifetime error category to the exhaustive public
`ActivityOptionsErrorKind` enum. Existing struct
literals and exhaustive matches need updates. The cooperative error variants
also extend an existing exhaustive public enum. The maintainer approved Rust
SDK 3.0.0 in the [October 3 release decision](https://github.com/durable-workflow/sdk-rust/pull/55#issuecomment-5966048960).
The [migration and release proposal](migrating-to-v3.md) covers these source
changes, historical defaults, upgrade order and rollback. Approval resolves the
major-version decision. Source qualification, protocol freeze and the published
mixed-language cancellation acceptance scenario remain release gates. The
candidate does not change a published artifact.

## Native cancellation scopes

Native Server advertises `server_capabilities.cancellation_scopes` version 1
(durable-workflow/server#1800). A cooperative worker reads it at registration
and refreshes it from each workflow poll. With it, workflow code opens scopes
(`WorkflowContext::open_cancellation_scope`), starts activities, timers and
child workflows in them, and requests a scope's cancellation with
`CancellationScope::cancel`, which authors `request_scope_cancellation` at the
next authored sequence. Replay matches the command to its
`ScopeCancellationRequested` step and delivers the request only after replay
has passed that step, at the scope call the workflow then awaits. A call
started with `WorkflowContext::start` is that boundary when it is awaited.
Scoped children carry `cancellation_scope_id`. A delivery that Native holds with
`cancellation_scope_child_completion_not_established` completes the turn
without commands, and the child's close wakes the run for the next delivery.
Local activities are refused in a scope before anything is sent, and so are
`Abandon` activities unless `activity_cancellation_policies` lists `abandon`
(Native 3.67.0, durable-workflow/server#1808, sdk-rust#600). Native's delivery
leaves an `Abandon` activity running with an `abandoned` receipt and writes
nothing for it. Awaiting it returns its outcome when history records the
outcome before `CancellationScopeDelivered`, and the scope's cancellation
otherwise; replay refuses a scope fence on an `Abandon` activity. Without the
capability, scopes keep returning `cancellation_scope_execution_not_supported`.

Signal and condition waits join a scope when `member_kinds` lists
`signal_wait` and `condition_wait` (Native 3.63.0, durable-workflow/server#1808,
sdk-rust#572); otherwise they are refused as above. `open_signal_wait` and
`open_condition_wait` carry `cancellation_scope_id`, and a condition wait's
timeout timer joins the scope with it. A wait can be the delivery boundary
(`call_kind` `signal` or `condition`), and the `deliver` response's
`wait_cancellations` are checked against the refreshed history: one receipt per
frozen wait, naming this preparation's `SignalWaitCancelled` or
`ConditionWaitCancelled`, or the outcome the wait kept. Replay recomputes each
preparation's `wait_members` and their descriptor hashes (SHA-256 over PHP's
`json_encode` of the facts, group frames in Native's key order with their
failure policy), and refuses a wait cancellation that names another
preparation, request, schema, timeout or opening, or that joins another outcome
of the same wait. A cancelled wait is never reopened or evaluated: awaiting it
after its scope's delivery returns `CancellationScopeRequested`. A signal kept
on the wait at the fence (Server #1882) is applied to that wait on its own task
and not handed to another wait. When `delivery_call_kinds` lists
`selection_handle`, awaiting a resolved scoped selection's other member after
the scope is cancelled delivers at that handle, with the member's operation
range. Where history records no scoped wait at a position where workflow code
now opens one, replay returns the refusal the run got on a Server that did not
list waits.

An update handler can request a scope's cancellation through its
`QueryContext` (sdk-rust#551). The worker puts the handler's
`request_scope_cancellation` commands ahead of `complete_update` in the update's
completion, so Native records each at the next authored sequence. An update-only
claim never delivers. Rust doesn't replay update handlers, so workflow replay
leaves out a `ScopeCancellationRequested` step that shares its
`workflow_task_id` with the run's `UpdateApplied` or `UpdateCompleted`. That
step is neither a recorded command nor an authored request that holds back
delivery.

## Candidate scoped delivery

The private scope opt-ins (now superseded by the capability above) consume scalar calls and flat or nested `parallel`
groups of remote activities, timers, children and conditions. The complete group
is checked against its original definitions, policies, member addresses and paths
before workflow code receives `CancellationScopeRequested`. Earlier completed
members do not hide pending siblings. A committed condition is interrupted
without evaluating its predicate. Replacement replay retains the original group
span, cleanup sequence, context and deadline.

Shielded cleanup timers carry only the original scope, request and delivery
references. Server derives their immutable authority and rejects a timer that
would reach its ceiling. Unsupported local, signal, selection, incomplete or
mixed-scope groups are refused before the workflow factory runs. An ancestor
delivery restores each included descendant's original accepted context as code
unwinds. Shielded branches remain unaffected. Cleanup timers in each included
scope retain its own request, the ancestor receipt and its narrower authority
ceiling. Replacement replay preserves the recorded clock and immutable metadata.
Pending ancestor requests keep the original authored boundary without entering
cleanup. Competing roots, overlapping deliveries, subtree local callbacks and
root/scope composition remain gated.

## Remaining qualification

Complete the remaining scoped consumers, competitive qualification and exact
published artifacts. Do not subtract the host clock from the deadline in workflow code.
The runtime continues enforcing the original deadline and fencing task and
activity ownership. Rust local activities and worker affinity remain unsupported.

Connected qualification must cover the PHP parent, Python child, Rust remote
activity and PHP local activity together. Both callbacks must stop without
application heartbeats. A replacement after SIGKILL during cleanup must replay
the same boundary and finish before the original 30-second deadline. Record
supported workflow lease, heartbeat and repair settings with that scenario.
Exact published artifacts and one cascade inspection view remain required before
release claims.
