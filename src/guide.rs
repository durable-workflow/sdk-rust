//! The guide: one page for each subject.
//!
//! Begin with the [first workflow](crate). The
//! [Rust guide](https://durable-workflow.com/docs/polyglot/rust/) of the main documentation has
//! sagas and worker sessions.

#[doc = include_str!("guide/connection.md")]
pub mod connection {}
#[doc = include_str!("guide/starting.md")]
pub mod starting {}
#[doc = include_str!("guide/messages.md")]
pub mod messages {}
#[doc = include_str!("guide/activities.md")]
pub mod activities {}
#[doc = include_str!("guide/errors.md")]
pub mod errors {}
#[doc = include_str!("guide/workers.md")]
pub mod workers {}
#[doc = include_str!("guide/other_workflows.md")]
pub mod other_workflows {}
#[doc = include_str!("guide/parallel.md")]
pub mod parallel {}
#[doc = include_str!("guide/cancellation.md")]
pub mod cancellation {}
#[doc = include_str!("guide/testing.md")]
pub mod testing {}
#[doc = include_str!("guide/versioning.md")]
pub mod versioning {}
#[doc = include_str!("guide/operations.md")]
pub mod operations {}
#[doc = include_str!("guide/observing.md")]
pub mod observing {}
#[cfg(feature = "telemetry")]
#[doc = include_str!("guide/telemetry.md")]
pub mod telemetry {}
