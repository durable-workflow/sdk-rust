use std::time::Duration;

use durable_workflow_laravel::durable_workflow::WorkflowResultOptions;
use durable_workflow_laravel::{DurableWorkflow, DurableWorkflowServiceProvider, Error};
use laravel::console::{Console, command};
use laravel::prelude::Inject;

pub fn run() -> std::process::ExitCode {
    laravel::Application::configure()
        .with_providers(|providers| {
            providers.add(
                DurableWorkflowServiceProvider::new().worker(|mut worker, _| {
                    worker.register_typed_workflow(
                        "shared-default.rust-workflow",
                        |ctx, (): ()| async move {
                            ctx.activity_typed::<_, String>("shared-default.php-activity", ())
                                .await
                        },
                    );
                    worker.register_typed_activity(
                        "shared-default.rust-activity",
                        |_, (): ()| async { Ok("rust") },
                    );
                    Ok(worker)
                }),
            );
        })
        .run()
}

#[command("shared-default:verify")]
async fn verify(workflows: Inject<DurableWorkflow>, console: &mut Console) -> laravel::Result<()> {
    if workflows.task_queue() != "default" {
        return Err(Error::Config(format!(
            "expected the default queue, got {:?}",
            workflows.task_queue()
        ))
        .into());
    }

    let workflow_type = "shared-default.rust-workflow";
    let workflow = workflows.start(workflow_type, ()).await?;
    let mut wait = WorkflowResultOptions::default();
    wait.timeout = Duration::from_secs(30);
    wait.poll_interval = Duration::from_millis(200);
    let result: String = workflow.result_with(wait).await?;
    if result != "php" {
        return Err(Error::Config(format!(
            "{workflow_type} returned {result:?}, expected \"php\""
        ))
        .into());
    }
    console.line(format!("{workflow_type} returned {result}"));
    Ok(())
}
