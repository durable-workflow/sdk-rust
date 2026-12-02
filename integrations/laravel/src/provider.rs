use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use durable_workflow::{Client, Worker};
use laravel::Application;
use laravel::config::{Config, Env};
use laravel::container::{Container, Registrar};
use laravel::foundation::ServiceProvider;

use crate::command::WorkCommand;
use crate::config::{DEVELOPMENT_TOKEN, validate_poll_timeout};
use crate::error::RuntimeContext;
use crate::{DurableWorkflow, DurableWorkflowConfig, Error, Result};

type Registration =
    Arc<dyn Fn(Worker, &Application) -> durable_workflow::Result<Worker> + Send + Sync>;

struct EnvironmentHasCredentials(bool);
struct RuntimeConfig(DurableWorkflowConfig);

/// Registers Durable Workflow in a Laravel for Rust application.
///
/// The provider:
///
/// 1. sets the [`DurableWorkflowConfig`] section from the environment,
/// 2. registers the SDK [`Client`], the [`DurableWorkflow`] entry point and the
///    [`DurableWorkflowWorkers`] factory as singletons, built the first time something resolves
///    them,
/// 3. adds the `durable-workflow:work` command, and
/// 4. validates the configuration when the application boots.
///
/// The workflows and activities that `durable-workflow:work` runs are registered with
/// [`worker`](Self::worker):
///
/// ```no_run
/// use durable_workflow_laravel::DurableWorkflowServiceProvider;
///
/// fn main() -> std::process::ExitCode {
///     laravel::Application::configure()
///         .with_providers(|providers| {
///             providers.add(DurableWorkflowServiceProvider::new().worker(|mut worker, _app| {
///                 worker.register_workflow("orders.checkout", |ctx, input| async move {
///                     ctx.activity("orders.charge", input).await
///                 });
///                 worker.register_activity("orders.charge", |_ctx, input| async move { Ok(input) });
///                 Ok(worker)
///             }));
///         })
///         .run()
/// }
/// ```
#[derive(Clone, Default)]
pub struct DurableWorkflowServiceProvider {
    registrations: Vec<Registration>,
}

impl DurableWorkflowServiceProvider {
    /// A provider with no worker registrations.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Configure the worker that `durable-workflow:work` runs: register workflows, activities,
    /// queries and updates, and set worker options.
    ///
    /// The callback receives the worker, built from the configuration, and the application. SDK
    /// tasks run outside the application's context, so an activity that needs Laravel services
    /// runs its body in [`Application::scope`], which gives each call a fresh context:
    ///
    /// ```no_run
    /// # use durable_workflow_laravel::DurableWorkflowServiceProvider;
    /// # pub struct Mailer;
    /// # impl Mailer { async fn welcome(&self, email: &str) -> laravel::Result<()> { Ok(()) } }
    /// DurableWorkflowServiceProvider::new().worker(|mut worker, app| {
    ///     let app = app.clone();
    ///     worker.register_typed_activity("users.welcome", move |_ctx, email: String| {
    ///         let app = app.clone();
    ///         async move {
    ///             app.scope(async || laravel::resolve::<Mailer>().await?.welcome(&email).await)
    ///                 .await
    ///                 .map_err(|error: laravel::Error| {
    ///                     durable_workflow::ActivityError::new("laravel", error.to_string()).into()
    ///                 })
    ///         }
    ///     });
    ///     Ok(worker.max_concurrent_activity_tasks(4))
    /// });
    /// ```
    ///
    /// Callbacks run in the order they were added, each time the command builds a worker.
    #[must_use]
    pub fn worker<F>(mut self, configure: F) -> Self
    where
        F: Fn(Worker, &Application) -> durable_workflow::Result<Worker> + Send + Sync + 'static,
    {
        self.registrations.push(Arc::new(configure));
        self
    }
}

impl fmt::Debug for DurableWorkflowServiceProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DurableWorkflowServiceProvider")
            .field("worker_registrations", &self.registrations.len())
            .finish()
    }
}

impl ServiceProvider for DurableWorkflowServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        let settings = DurableWorkflowConfig::from_env(env);
        config.set(EnvironmentHasCredentials(settings.has_credentials()));
        config.set(settings);
    }

    fn register(&self, app: &mut Registrar) {
        app.singleton(|app: Container| async move {
            let mut config = section(&app).clone();
            if app.config().app.env.is_local()
                && !app.config().section::<EnvironmentHasCredentials>().0
                && config.allows_development_credential()
            {
                config.token = Some(DEVELOPMENT_TOKEN.to_owned());
                tracing::info!(
                    "Using the Durable Workflow development credential for the local runtime."
                );
            }
            Ok(RuntimeConfig(config))
        });
        app.singleton(|app: Container| async move {
            Ok(app.resolve::<RuntimeConfig>().await?.0.client()?)
        });
        app.singleton(|app: Container| async move {
            let client = app.resolve::<Client>().await?;
            Ok(
                DurableWorkflow::new(Client::clone(&client), section(&app).task_queue.clone())
                    .with_runtime_context(RuntimeContext::client(section(&app))),
            )
        });
        let registrations = self.registrations.clone();
        app.singleton(move |app: Container| {
            let registrations = registrations.clone();
            async move {
                let config = app.resolve::<RuntimeConfig>().await?.0.clone();
                Ok(DurableWorkflowWorkers {
                    config,
                    registrations,
                })
            }
        });
        app.commands().add::<WorkCommand>();
    }

    async fn boot(&self, app: &Container) -> laravel::Result<()> {
        section(app).validate()?;
        Ok(())
    }
}

fn section(app: &Container) -> &DurableWorkflowConfig {
    app.config().section::<DurableWorkflowConfig>()
}

/// How `durable-workflow:work` overrides the configuration for one worker.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct WorkerOptions {
    /// Poll this task queue instead of the configured one.
    pub queue: Option<String>,
    /// Use this long-poll timeout instead of the configured one.
    pub poll_timeout_seconds: Option<u64>,
    /// Report this worker ID instead of the configured or generated one.
    pub worker_id: Option<String>,
}

/// Builds the workers that `durable-workflow:work` runs, from the configuration and the
/// provider's [`worker`](DurableWorkflowServiceProvider::worker) callbacks.
#[derive(Clone)]
pub struct DurableWorkflowWorkers {
    config: DurableWorkflowConfig,
    registrations: Vec<Registration>,
}

impl DurableWorkflowWorkers {
    pub(crate) fn runtime_error(&self, error: durable_workflow::Error) -> Error {
        RuntimeContext::worker(&self.config).report(error)
    }

    /// The task queue a worker polls with `options`.
    #[must_use]
    pub fn task_queue(&self, options: &WorkerOptions) -> String {
        options
            .queue
            .clone()
            .unwrap_or_else(|| self.config.task_queue.clone())
    }

    /// Build a worker with the worker credential, then run every registration callback on it.
    ///
    /// # Errors
    ///
    /// Fails when no callback is registered, when the configuration or an override is invalid,
    /// when a callback fails, or when a callback registers a handler name twice.
    pub fn make(&self, app: &Application, options: &WorkerOptions) -> Result<Worker> {
        if self.registrations.is_empty() {
            return Err(Error::Config(
                "no workflows or activities are registered; add them with DurableWorkflowServiceProvider::worker".to_owned(),
            ));
        }
        let task_queue = self.task_queue(options);
        if task_queue.trim().is_empty() {
            return Err(Error::Config("the task queue must not be empty".to_owned()));
        }
        let poll_timeout = options
            .poll_timeout_seconds
            .unwrap_or(self.config.poll_timeout_seconds);
        validate_poll_timeout(poll_timeout)?;

        let mut worker = Worker::new(self.config.worker_client()?, task_queue)
            .poll_timeout(Duration::from_secs(poll_timeout));
        if let Some(worker_id) = options
            .worker_id
            .as_ref()
            .or(self.config.worker_id.as_ref())
        {
            worker = worker.worker_id(worker_id.clone());
        }
        for registration in &self.registrations {
            worker = registration(worker, app)?;
        }
        worker
            .validate_registration()
            .map_err(|error| Error::Config(error.to_string()))?;
        Ok(worker)
    }
}

impl fmt::Debug for DurableWorkflowWorkers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DurableWorkflowWorkers")
            .field("config", &self.config)
            .field("registrations", &self.registrations.len())
            .finish()
    }
}
