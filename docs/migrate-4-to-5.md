# Migrate from Rust SDK 4 to 5

Update `durable-workflow` to major version 5. Replace SDK-facing
`chrono::DateTime<chrono::Utc>` with `durable_workflow::jiff::Timestamp`.
The re-export uses the same Jiff version as the SDK.

| API | Version 5 type |
| --- | --- |
| `WorkflowContext::replay_now()`, `QueryContext::replay_now()` | `Result<Timestamp>` |
| `ActivityHeartbeatCheckpoint::acknowledged_at()` | `&Timestamp` |
| `ActivityContext::last_heartbeat_at()` | `Option<&Timestamp>` |
| `CancellationContext::requested_at()`, `deadline()` | `Timestamp` |
| `ScopedCancellationLineage::deadline()` | `Timestamp` |
| `ScopedCancellationContext::requested_at()`, `root_deadline()`, `deadline()` | `Timestamp` |
| `CancellationScopeDeliveryBudget::restrict(deadline)` | `Timestamp` argument |
| `CancellationScopeDeliveryReceipt::authority_deadline()` | `Timestamp` |

Parse an RFC 3339 string with `text.parse::<Timestamp>()`. Use
`later.duration_since(earlier)` to get a `jiff::SignedDuration`. Use
`format!("{timestamp:.6}")` for UTC output with six fractional digits.

Remove `chrono` from your manifest if your application only used it for
these SDK APIs.
