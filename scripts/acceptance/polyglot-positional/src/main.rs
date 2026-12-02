use durable_workflow::{Client, Worker};
use std::{env, time::Duration};

#[tokio::main]
async fn main() -> durable_workflow::Result<()> {
    let runtime = env::var("DURABLE_WORKFLOW_RUNTIME_URL").expect("runtime URL");
    let queue = env::var("DURABLE_WORKFLOW_TASK_QUEUE").expect("isolated task queue");
    let token = env::var("DURABLE_WORKFLOW_WORKER_TOKEN").expect("worker token");
    let client = Client::builder(runtime).token(Some(token)).build()?;
    let mut worker = Worker::new(client, queue)
        .worker_id("positional-acceptance-rust")
        .poll_timeout(Duration::from_secs(1));

    worker.register_typed_activity_args(
        "positional.rust-charge",
        |_, (order, cents): (String, u64)| async move { Ok(format!("rust:{order}:{cents}")) },
    );
    worker.register_typed_activity_args(
        "positional.rust-total",
        |_, (cents,): (Vec<u64>,)| async move {
            Ok(format!("rust:total:{}", cents.into_iter().sum::<u64>()))
        },
    );
    worker.register_typed_workflow("positional.rust-workflow", |context, (): ()| async move {
        let charge: String = context
            .activity_typed("positional.php-charge", ("order-42", 500_u64))
            .await?;
        let total: String = context
            .activity_typed("positional.php-total", (vec![12_u64, 34],))
            .await?;
        Ok([charge, total])
    });

    let mut shutdown = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("install SIGTERM handler");
    worker
        .run_until(async {
            shutdown.recv().await;
        })
        .await
}
