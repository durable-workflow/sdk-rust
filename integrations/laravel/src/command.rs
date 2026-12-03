use laravel::Application;
use laravel::console::{Console, clap};
use laravel::container::Inject;

use crate::config::MAX_POLL_TIMEOUT_SECONDS;
use crate::{DurableWorkflowWorkers, WorkerOptions};

/// Run a Durable Workflow worker until Ctrl+C or SIGTERM.
///
/// The worker polls the configured task queue with the worker credential and runs the workflows
/// and activities registered with
/// [`DurableWorkflowServiceProvider::worker`](crate::DurableWorkflowServiceProvider::worker). On
/// Ctrl+C or SIGTERM it stops polling, finishes the tasks it holds, and exits with status 0.
#[derive(clap::Parser, Debug)]
#[command(name = "durable-workflow:work")]
pub struct WorkCommand {
    /// Poll this task queue instead of the configured one.
    #[arg(long)]
    queue: Option<String>,
    /// The long-poll timeout in seconds, from 0 to 60.
    #[arg(long, value_parser = clap::value_parser!(u64).range(0..=MAX_POLL_TIMEOUT_SECONDS))]
    poll_timeout: Option<u64>,
    /// Report this worker ID to the Server.
    #[arg(long)]
    worker_id: Option<String>,
}

#[laravel::console::command]
impl WorkCommand {
    async fn handle(
        self,
        app: &Application,
        console: &mut Console,
        workers: Inject<DurableWorkflowWorkers>,
    ) -> laravel::Result<()> {
        let options = WorkerOptions {
            queue: self.queue,
            poll_timeout_seconds: self.poll_timeout,
            worker_id: self.worker_id,
        };
        let worker = workers.make(app, &options)?;
        let shutdown = console.trap_shutdown()?;
        worker
            .run_until_with_registration(async move { shutdown.wait().await }, |_| {
                let line = format!(
                    "Registered and polling: runtime={} namespace={} queue={} workflows=[{}] activities=[{}] credential_role=worker.",
                    workers.runtime_host(),
                    worker.namespace(),
                    worker.task_queue(),
                    worker.workflow_types().join(", "),
                    worker.activity_types().join(", "),
                );
                let mut output = String::with_capacity(line.len());
                for character in line.chars() {
                    if character.is_control() {
                        output.extend(character.escape_debug());
                    } else {
                        output.push(character);
                    }
                }
                console.info(output);
            })
            .await
            .map_err(|error| workers.runtime_error(error))?;
        console.info("Durable Workflow worker stopped.");
        Ok(())
    }
}
