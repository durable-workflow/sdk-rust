use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use durable_workflow::{
    Client, OpenRunPolicy, Uuid, Value, WorkflowCommandOptions, WorkflowHandle,
    WorkflowResultOptions, WorkflowStartOptions, WorkflowStartOutcome,
};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::error::RuntimeContext;
use crate::testing::DurableWorkflowFake;
use crate::{Error, Result};

/// Start and interact with workflows from a Laravel application.
///
/// This is the counterpart of the PHP bridge's `DurableWorkflow` facade. The service provider
/// registers it in the container, so a handler takes it as an `Inject<DurableWorkflow>` argument,
/// and other code calls [`workflows()`](crate::workflows):
///
/// ```no_run
/// use durable_workflow_laravel::DurableWorkflow;
/// use laravel::prelude::*;
///
/// #[derive(serde::Deserialize, serde::Serialize, laravel::validation::Validate)]
/// struct Order { id: u64 }
///
/// async fn store(workflows: Inject<DurableWorkflow>, Json(order): Json<Order>) -> laravel::Result<String> {
///     let workflow = workflows.start("orders.checkout", order).await?;
///
///     Ok(workflow.id().to_owned())
/// }
///
/// async fn approve(workflows: Inject<DurableWorkflow>, Params(id): Params<String>) -> laravel::Result<()> {
///     workflows.signal(&id, "approve", ()).await?;
///
///     Ok(())
/// }
/// ```
///
/// Workflows start on the configured task queue with a generated ID unless [`StartOptions`]
/// name others. In tests, [`DurableWorkflow::fake`] replaces the service with a fake that records
/// what the application does.
#[derive(Clone)]
pub struct DurableWorkflow {
    backend: Backend,
    task_queue: String,
    runtime: Option<Arc<RuntimeContext>>,
    /// When the Server last confirmed that it deduplicates request IDs.
    request_keys_confirmed: Arc<Mutex<Option<Instant>>>,
}

/// How long a positive `command_request_keys` answer is reused.
const REQUEST_KEYS_CONFIRMATION: Duration = Duration::from_secs(60);

// The service lives in the container behind an `Arc`, so the size difference costs nothing.
#[allow(clippy::large_enum_variant)]
#[derive(Clone)]
enum Backend {
    Client(Client),
    Fake(Arc<DurableWorkflowFake>),
}

impl DurableWorkflow {
    /// Use `client`, starting workflows on `task_queue` by default.
    pub fn new(client: Client, task_queue: impl Into<String>) -> Self {
        Self {
            backend: Backend::Client(client),
            task_queue: task_queue.into(),
            runtime: None,
            request_keys_confirmed: Arc::default(),
        }
    }

    pub(crate) fn with_runtime_context(mut self, runtime: RuntimeContext) -> Self {
        self.runtime = Some(Arc::new(runtime));
        self
    }

    /// Record calls in `fake` instead of sending them, starting workflows on `task_queue` by
    /// default.
    ///
    /// In a Laravel test, [`DurableWorkflow::fake`] builds the fake and swaps it in for you.
    pub fn with_fake(fake: Arc<DurableWorkflowFake>, task_queue: impl Into<String>) -> Self {
        Self {
            backend: Backend::Fake(fake),
            task_queue: task_queue.into(),
            runtime: None,
            request_keys_confirmed: Arc::default(),
        }
    }

    /// The SDK client, for operations this entry point doesn't cover, or `None` for a fake.
    #[must_use]
    pub fn client(&self) -> Option<&Client> {
        match &self.backend {
            Backend::Client(client) => Some(client),
            Backend::Fake(_) => None,
        }
    }

    /// The task queue that [`start`](Self::start) uses unless the options name another.
    #[must_use]
    pub fn task_queue(&self) -> &str {
        &self.task_queue
    }

    /// Start a workflow of `workflow_type` with `input`, on the configured task queue and with a
    /// generated workflow ID. Server applies any namespace timeout limits.
    ///
    /// # Errors
    ///
    /// Returns the SDK's error, such as a duplicate workflow ID or a transport failure.
    pub async fn start<T: Serialize>(
        &self,
        workflow_type: &str,
        input: T,
    ) -> Result<WorkflowInstance> {
        self.start_with(workflow_type, input, StartOptions::new())
            .await
    }

    /// Start a workflow with explicit options.
    ///
    /// # Errors
    ///
    /// Returns the SDK's error, such as invalid timeouts, a duplicate workflow ID or a transport
    /// failure.
    pub async fn start_with<T: Serialize>(
        &self,
        workflow_type: &str,
        input: T,
        options: StartOptions,
    ) -> Result<WorkflowInstance> {
        let task_queue = options
            .task_queue
            .unwrap_or_else(|| self.task_queue.clone());
        let workflow_id = options
            .workflow_id
            .unwrap_or_else(|| generate_workflow_id(workflow_type));
        let timeouts = options.timeouts;
        match &self.backend {
            Backend::Client(client) => {
                let handle = client
                    .start_workflow_with_options(
                        workflow_type,
                        &task_queue,
                        &workflow_id,
                        timeouts,
                        input,
                    )
                    .await
                    .map_err(|error| runtime_error(self.runtime.as_deref(), error))?;
                Ok(WorkflowInstance::started(handle, self.runtime.clone()))
            }
            Backend::Fake(fake) => {
                let started =
                    fake.record_start(workflow_type, &workflow_id, &task_queue, &timeouts, &input)?;
                Ok(WorkflowInstance {
                    id: started.workflow_id,
                    run_id: started.run_id,
                    workflow_type: Some(started.workflow_type),
                    target: Target::Fake(Arc::clone(fake)),
                    runtime: None,
                })
            }
        }
    }

    /// Start a workflow with a stable ID or return its active run.
    ///
    /// The boolean is true when the Server creates a run. On reuse the
    /// original input remains in effect. An active run must have the requested
    /// workflow type. The Server refuses an ID whose run has already closed.
    ///
    /// # Errors
    /// Returns [`Error::WorkflowIdReservedForType`] for an active run of another
    /// type, and an error for an empty ID, a closed run, or a failed request.
    pub async fn start_once<T: Serialize>(
        &self,
        workflow_id: &str,
        workflow_type: &str,
        input: T,
    ) -> Result<(WorkflowInstance, bool)> {
        if workflow_id.trim().is_empty() {
            return Err(Error::Config("start_once requires a workflow ID".into()));
        }
        match &self.backend {
            Backend::Client(client) => {
                let receipt = client
                    .start_workflow_with_duplicate_policy(
                        workflow_type,
                        &self.task_queue,
                        workflow_id,
                        WorkflowStartOptions::default(),
                        OpenRunPolicy::UseExisting,
                        input,
                    )
                    .await
                    .map_err(|error| runtime_error(self.runtime.as_deref(), error))?;
                let newly_started = receipt.outcome == WorkflowStartOutcome::StartedNew;
                if !newly_started {
                    Error::check_start_once_type(
                        workflow_id,
                        &receipt.workflow.workflow_type,
                        workflow_type,
                    )?;
                }
                Ok((
                    WorkflowInstance::started(receipt.workflow, self.runtime.clone()),
                    newly_started,
                ))
            }
            Backend::Fake(fake) => {
                let (run, newly_started) =
                    fake.record_start_once(workflow_type, workflow_id, &self.task_queue, &input)?;
                Ok((
                    WorkflowInstance {
                        id: workflow_id.to_owned(),
                        run_id: Some(run.run_id),
                        workflow_type: Some(run.workflow_type),
                        target: Target::Fake(Arc::clone(fake)),
                        runtime: None,
                    },
                    newly_started,
                ))
            }
        }
    }

    /// A handle to the workflow with `workflow_id`, without contacting the Server.
    ///
    /// Signals, queries, updates, cancellation and waiting for the result go to the workflow's
    /// current run.
    #[must_use]
    pub fn workflow(&self, workflow_id: impl Into<String>) -> WorkflowInstance {
        let id = workflow_id.into();
        let target = match &self.backend {
            Backend::Client(client) => Target::Server(client.workflow_handle(id.clone(), None)),
            Backend::Fake(fake) => Target::Fake(Arc::clone(fake)),
        };
        WorkflowInstance {
            id,
            run_id: None,
            workflow_type: None,
            target,
            runtime: self.runtime.clone(),
        }
    }

    /// Send the signal `name` with `input` to the workflow with `workflow_id`.
    ///
    /// # Errors
    ///
    /// Returns the SDK's error, such as an unknown workflow or a closed run.
    pub async fn signal<T: Serialize>(
        &self,
        workflow_id: &str,
        name: &str,
        input: T,
    ) -> Result<()> {
        self.workflow(workflow_id).signal(name, input).await
    }

    /// Whether the Server deduplicates caller command keys. The fake always does.
    pub(crate) async fn deduplicates_signal_request_ids(&self) -> Result<bool> {
        match &self.backend {
            Backend::Client(client) => {
                let confirmed = |state: &Mutex<Option<Instant>>| {
                    state
                        .lock()
                        .ok()
                        .and_then(|at| *at)
                        .is_some_and(|at| at.elapsed() < REQUEST_KEYS_CONFIRMATION)
                };
                if confirmed(&self.request_keys_confirmed) {
                    return Ok(true);
                }
                let info = client
                    .cluster_info()
                    .await
                    .map_err(|error| runtime_error(self.runtime.as_deref(), error))?;
                let supported = info["capabilities"]["command_request_keys"] == true;
                // Only a positive answer is reused, so a Server that gains the
                // capability is noticed on the next request.
                if supported && let Ok(mut at) = self.request_keys_confirmed.lock() {
                    *at = Some(Instant::now());
                }
                Ok(supported)
            }
            Backend::Fake(_) => Ok(true),
        }
    }

    /// Send the signal `name` with `input` to exactly the run `run_id`, with the caller command
    /// key `request_id`, as a signal URL does.
    pub(crate) async fn signal_run_with_request_id(
        &self,
        workflow_id: &str,
        run_id: &str,
        name: &str,
        input: Value,
        request_id: &str,
    ) -> Result<()> {
        match &self.backend {
            Backend::Client(client) => {
                client
                    .signal_workflow_run_with_request_id(
                        workflow_id,
                        run_id,
                        name,
                        input,
                        request_id,
                    )
                    .await
                    .map_err(|error| runtime_error(self.runtime.as_deref(), error))?;
            }
            Backend::Fake(fake) => fake.record_signal(workflow_id, name, &input)?,
        }
        Ok(())
    }

    /// Run the query `name` with `input` against the workflow with `workflow_id`.
    ///
    /// # Errors
    ///
    /// Returns the SDK's error, or [`Error::Json`](crate::Error::Json) when the result doesn't
    /// decode into `R`.
    pub async fn query<R: DeserializeOwned, T: Serialize>(
        &self,
        workflow_id: &str,
        name: &str,
        input: T,
    ) -> Result<R> {
        self.workflow(workflow_id).query(name, input).await
    }

    /// Send the update `name` with `input` to the workflow with `workflow_id`, and wait for its
    /// result.
    ///
    /// # Errors
    ///
    /// Returns the SDK's error, or [`Error::Json`](crate::Error::Json) when the result doesn't
    /// decode into `R`.
    pub async fn update<R: DeserializeOwned, T: Serialize>(
        &self,
        workflow_id: &str,
        name: &str,
        input: T,
    ) -> Result<R> {
        self.workflow(workflow_id).update(name, input).await
    }

    /// Request cancellation of the workflow with `workflow_id`.
    ///
    /// # Errors
    ///
    /// Returns the SDK's error, such as an unknown workflow or a closed run.
    pub async fn cancel(&self, workflow_id: &str, reason: Option<&str>) -> Result<()> {
        self.workflow(workflow_id).cancel(reason).await
    }
}

impl fmt::Debug for DurableWorkflow {
    /// Shows the backend kind only. The SDK client holds credentials.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let backend = match self.backend {
            Backend::Client(_) => "client",
            Backend::Fake(_) => "fake",
        };
        f.debug_struct("DurableWorkflow")
            .field("backend", &backend)
            .field("task_queue", &self.task_queue)
            .finish()
    }
}

/// The options of [`DurableWorkflow::start_with`].
///
/// ```
/// use durable_workflow_laravel::StartOptions;
///
/// let options = StartOptions::new()
///     .id("order-42")
///     .queue("orders")
///     .execution_timeout_seconds(86_400)
///     .run_timeout_seconds(3_600);
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StartOptions {
    workflow_id: Option<String>,
    task_queue: Option<String>,
    timeouts: WorkflowStartOptions,
}

impl StartOptions {
    /// Use a generated ID and the configured task queue. Leave both timeouts to Server policy.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Start the workflow with this ID instead of a generated one.
    #[must_use]
    pub fn id(mut self, workflow_id: impl Into<String>) -> Self {
        self.workflow_id = Some(workflow_id.into());
        self
    }

    /// Start the workflow on this task queue instead of the configured one.
    #[must_use]
    pub fn queue(mut self, task_queue: impl Into<String>) -> Self {
        self.task_queue = Some(task_queue.into());
        self
    }

    /// Set the timeout across continue-as-new runs. Pass zero to omit it.
    #[must_use]
    pub fn execution_timeout_seconds(mut self, seconds: u64) -> Self {
        self.timeouts = self.timeouts.execution_timeout_seconds(seconds);
        self
    }

    /// Set the timeout for each run. Pass zero to omit it.
    #[must_use]
    pub fn run_timeout_seconds(mut self, seconds: u64) -> Self {
        self.timeouts = self.timeouts.run_timeout_seconds(seconds);
        self
    }
}

/// A workflow that the application started or addresses by ID.
#[derive(Clone)]
pub struct WorkflowInstance {
    id: String,
    run_id: Option<String>,
    workflow_type: Option<String>,
    target: Target,
    runtime: Option<Arc<RuntimeContext>>,
}

#[allow(clippy::large_enum_variant)]
#[derive(Clone)]
enum Target {
    Server(WorkflowHandle),
    Fake(Arc<DurableWorkflowFake>),
}

impl WorkflowInstance {
    fn started(handle: WorkflowHandle, runtime: Option<Arc<RuntimeContext>>) -> Self {
        Self {
            id: handle.workflow_id.clone(),
            run_id: handle.run_id.clone(),
            workflow_type: Some(handle.workflow_type.clone()),
            target: Target::Server(handle),
            runtime,
        }
    }

    /// The workflow ID.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    /// The run that the start created, when this instance came from a start.
    #[must_use]
    pub fn run_id(&self) -> Option<&str> {
        self.run_id.as_deref()
    }

    /// The workflow type, when this instance came from a start.
    #[must_use]
    pub fn workflow_type(&self) -> Option<&str> {
        self.workflow_type.as_deref()
    }

    /// The SDK handle, or `None` for a fake.
    #[must_use]
    pub fn handle(&self) -> Option<&WorkflowHandle> {
        match &self.target {
            Target::Server(handle) => Some(handle),
            Target::Fake(_) => None,
        }
    }

    /// Send the signal `name` with `input` to the workflow's current run.
    ///
    /// # Errors
    ///
    /// Returns the SDK's error, such as a closed run or an undeclared signal.
    pub async fn signal<T: Serialize>(&self, name: &str, input: T) -> Result<()> {
        match &self.target {
            Target::Server(handle) => {
                handle
                    .signal(name, input)
                    .await
                    .map_err(|error| runtime_error(self.runtime.as_deref(), error))?;
            }
            Target::Fake(fake) => fake.record_signal(&self.id, name, &input)?,
        }
        Ok(())
    }

    /// Run the query `name` with `input` against the workflow's current run.
    ///
    /// # Errors
    ///
    /// Returns the SDK's error, or [`Error::Json`](crate::Error::Json) when the result doesn't
    /// decode into `R`.
    pub async fn query<R: DeserializeOwned, T: Serialize>(
        &self,
        name: &str,
        input: T,
    ) -> Result<R> {
        let value = match &self.target {
            Target::Server(handle) => handle
                .query(name, input)
                .await
                .map_err(|error| runtime_error(self.runtime.as_deref(), error))?,
            Target::Fake(fake) => fake.record_query(&self.id, name, &input)?,
        };
        Ok(serde_json::from_value(value)?)
    }

    /// Send the update `name` with `input` to the workflow's current run and wait for its result.
    ///
    /// # Errors
    ///
    /// Returns the SDK's error, or [`Error::Json`](crate::Error::Json) when the result doesn't
    /// decode into `R`.
    pub async fn update<R: DeserializeOwned, T: Serialize>(
        &self,
        name: &str,
        input: T,
    ) -> Result<R> {
        let value = match &self.target {
            Target::Server(handle) => handle
                .update(name, input, None)
                .await
                .map_err(|error| runtime_error(self.runtime.as_deref(), error))?,
            Target::Fake(fake) => fake.record_update(&self.id, name, &input)?,
        };
        Ok(serde_json::from_value(value)?)
    }

    /// Wait up to 30 seconds for the workflow's result.
    ///
    /// # Errors
    ///
    /// Returns the SDK's error for a failed, cancelled, terminated or timed-out workflow, or
    /// [`Error::Json`](crate::Error::Json) when the result doesn't decode into `R`.
    pub async fn result<R: DeserializeOwned>(&self) -> Result<R> {
        self.result_with(WorkflowResultOptions::default()).await
    }

    /// Wait for the workflow's result, polling and timing out as `options` say.
    ///
    /// # Errors
    ///
    /// As [`result`](Self::result).
    pub async fn result_with<R: DeserializeOwned>(
        &self,
        options: WorkflowResultOptions,
    ) -> Result<R> {
        match &self.target {
            Target::Server(handle) => handle
                .result_typed(options)
                .await
                .map_err(|error| runtime_error(self.runtime.as_deref(), error)),
            Target::Fake(fake) => Ok(serde_json::from_value(fake.record_result(&self.id)?)?),
        }
    }

    /// Request cancellation of the workflow's current run, with an optional reason.
    ///
    /// # Errors
    ///
    /// Returns the SDK's error, such as a closed run.
    pub async fn cancel(&self, reason: Option<&str>) -> Result<()> {
        let options = WorkflowCommandOptions {
            reason: reason.map(str::to_owned),
            ..WorkflowCommandOptions::default()
        };
        match &self.target {
            Target::Server(handle) => {
                handle
                    .cancel(options)
                    .await
                    .map_err(|error| runtime_error(self.runtime.as_deref(), error))?;
            }
            Target::Fake(fake) => fake.record_cancel(&self.id, reason),
        }
        Ok(())
    }
}

fn runtime_error(runtime: Option<&RuntimeContext>, error: durable_workflow::Error) -> Error {
    match runtime {
        Some(runtime) => runtime.report(error),
        None => error.into(),
    }
}

impl fmt::Debug for WorkflowInstance {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkflowInstance")
            .field("id", &self.id)
            .field("run_id", &self.run_id)
            .field("workflow_type", &self.workflow_type)
            .finish_non_exhaustive()
    }
}

/// A workflow ID such as `orders-checkout-6f1c…`: the type's letters and digits, then a UUID.
pub(crate) fn generate_workflow_id(workflow_type: &str) -> String {
    let mut prefix = String::with_capacity(workflow_type.len());
    for character in workflow_type.chars() {
        if character.is_ascii_alphanumeric() {
            prefix.push(character.to_ascii_lowercase());
        } else if !prefix.is_empty() && !prefix.ends_with('-') {
            prefix.push('-');
        }
    }
    let prefix = prefix.trim_end_matches('-');
    let prefix = if prefix.is_empty() {
        "workflow"
    } else {
        prefix
    };
    format!("{prefix}-{}", Uuid::new_v4().simple())
}

/// A start's input, query or update value, as JSON for the fake and its assertions.
pub(crate) fn to_json<T: Serialize>(value: &T) -> Result<Value> {
    Ok(serde_json::to_value(value)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_ids_start_with_a_slug_of_the_type() {
        let id = generate_workflow_id("Orders.Checkout::v2");
        assert!(id.starts_with("orders-checkout-v2-"), "{id}");
        assert_eq!(id.len(), "orders-checkout-v2-".len() + 32);
        assert!(generate_workflow_id("..").starts_with("workflow-"));
        assert_ne!(generate_workflow_id("a"), generate_workflow_id("a"));
    }
}
