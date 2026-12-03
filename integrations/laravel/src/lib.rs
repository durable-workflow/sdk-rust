//! # Durable Workflow for Laravel for Rust
//!
//! Run Durable Workflow from a [Laravel for Rust](https://laravel.com/rust) application: one
//! service provider reads the configuration, registers the client and the worker in the
//! container, and adds the `durable-workflow:work` command.
//!
//! ```no_run
//! use durable_workflow_laravel::prelude::*;
//! use laravel::prelude::*;
//!
//! async fn checkout(workflows: Inject<DurableWorkflow>, Params(order_id): Params<u64>) -> laravel::Result<String> {
//!     let workflow = workflows.start("orders.checkout", order_id).await?;
//!
//!     Ok(workflow.id().to_owned())
//! }
//!
//! fn main() -> std::process::ExitCode {
//!     Application::configure()
//!         .with_providers(|providers| {
//!             providers.add(DurableWorkflowServiceProvider::new().worker(|mut worker, _app| {
//!                 worker.register_typed_workflow("orders.checkout", |ctx: WorkflowContext, order_id: u64| async move {
//!                     ctx.activity_typed_with_options::<_, String>(
//!                         "orders.charge", ActivityOptions::new(), order_id,
//!                     ).await
//!                 });
//!                 worker.register_typed_activity("orders.charge", |_ctx, order_id: u64| async move {
//!                     Ok(format!("charged order {order_id}"))
//!                 });
//!                 Ok(worker)
//!             }));
//!         })
//!         .with_routing(|routing, _| {
//!             routing.api(|route| {
//!                 route.post("/orders/{order_id}/checkout", checkout);
//!             });
//!         })
//!         .run()
//! }
//! ```
//!
//! Run the worker with `laravel durable-workflow:work` during development or
//! use `cargo run -- durable-workflow:work` without the CLI. In production,
//! pass `durable-workflow:work` to your release binary. Ctrl+C or SIGTERM stops
//! the worker after its current tasks.
//!
//! | Laravel piece | Here |
//! | --- | --- |
//! | Service provider | [`DurableWorkflowServiceProvider`] |
//! | Config section | [`DurableWorkflowConfig`], from `DURABLE_WORKFLOW_*` variables |
//! | Facade | [`DurableWorkflow`], injected with `Inject<DurableWorkflow>` or resolved with [`workflows()`] |
//! | Worker command | `durable-workflow:work` |
//! | Test fake | [`DurableWorkflow::fake`] and [`testing::DurableWorkflowFake`] |
//!
//! The crate pins one exact `laravel-rust` release, named in its README. Laravel for Rust is
//! 0.1.x, so each new Laravel release gets a matching release of this crate.

#![warn(missing_docs)]

mod activity;
mod client;
mod command;
mod config;
mod error;
mod provider;
pub mod signal_url;
pub mod testing;

pub use crate::activity::LaravelWorkerExt;
pub use crate::client::{DurableWorkflow, StartOptions, WorkflowInstance};
pub use crate::command::WorkCommand;
pub use crate::config::{
    DEFAULT_NAMESPACE, DEFAULT_POLL_TIMEOUT_SECONDS, DEFAULT_RUNTIME_URL, DEFAULT_TASK_QUEUE,
    DurableWorkflowConfig, MAX_POLL_TIMEOUT_SECONDS,
};
pub use crate::error::{Error, Result};
pub use crate::provider::{DurableWorkflowServiceProvider, DurableWorkflowWorkers, WorkerOptions};
pub use crate::signal_url::SignalUrl;
/// The core SDK used by this integration, including its client and testing utilities.
pub use durable_workflow;

/// Imports for registering workflows and activities and using the SDK from Laravel handlers.
pub mod prelude {
    pub use crate::{
        DurableWorkflow, DurableWorkflowServiceProvider, LaravelWorkerExt, StartOptions,
        WorkflowInstance, durable_workflow, workflows,
    };
    pub use durable_workflow::{
        ActivityContext, ActivityError, ActivityOptions, ActivityRetryPolicy, Value, Worker,
        WorkflowContext, json, wait_condition,
    };
}

/// Resolve the application's [`DurableWorkflow`] from anywhere the application runs, such as a
/// job or a scheduled task. Handlers usually take `Inject<DurableWorkflow>` instead.
///
/// ```no_run
/// # async fn example() -> laravel::Result<()> {
/// durable_workflow_laravel::workflows()
///     .await?
///     .signal("order-42", "approve", ())
///     .await?;
/// # Ok(()) }
/// ```
///
/// # Errors
///
/// Fails when the provider isn't registered or the client can't be built.
///
/// # Panics
///
/// Panics outside the application, as `laravel::resolve` does.
#[track_caller]
pub fn workflows()
-> impl Future<Output = laravel::Result<laravel::container::Inject<DurableWorkflow>>> + Send {
    laravel::resolve::<DurableWorkflow>()
}
