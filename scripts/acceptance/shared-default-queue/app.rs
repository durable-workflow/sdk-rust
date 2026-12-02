use std::time::Duration;

use durable_workflow::WorkflowResultOptions;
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

    for (workflow_type, expected) in [
        ("shared-default.php-workflow", "rust"),
        ("shared-default.rust-workflow", "php"),
    ] {
        let workflow = workflows.start(workflow_type, ()).await?;
        let result: String = workflow
            .result_with(WorkflowResultOptions {
                timeout: Duration::from_secs(30),
                poll_interval: Duration::from_millis(200),
            })
            .await?;
        if result != expected {
            return Err(Error::Config(format!(
                "{workflow_type} returned {result:?}, expected {expected:?}"
            ))
            .into());
        }
        console.line(format!("{workflow_type} returned {result}"));
    }
    Ok(())
}
