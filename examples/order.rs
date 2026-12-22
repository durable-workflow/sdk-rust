//! An order: charge it, wait, ship it.
//!
//! With a Server on port 8080, start the worker, and place an order in a second
//! terminal:
//!
//! ```sh
//! cargo run --example order
//! cargo run --example order -- 1001
//! ```
//!
//! Stop the worker during the wait and start it again: it ships the order, and it
//! doesn't charge a second time.
use std::time::Duration;

use durable_workflow::{Client, Result, Worker, WorkflowContext};

// homepage:start
async fn order(ctx: WorkflowContext, id: String) -> Result<String> {
    // The Server records each finished step.
    // After a crash, the workflow goes on
    // from there.
    ctx.activity_typed::<_, ()>("charge", id.clone()).await?;

    // 30 seconds or three days:
    // no process has to stay up.
    ctx.sleep(Duration::from_secs(30)).await?;

    let tracking = ctx.activity_typed("ship", id).await?;
    Ok(tracking)
}
// homepage:end

pub fn register(worker: &mut Worker) {
    // homepage:start
    worker.register_typed_workflow("order", order);
    // homepage:end
    worker.register_typed_activity("charge", |_ctx, id: String| async move {
        println!("Charging for order {id}");
        Ok(())
    });
    worker.register_typed_activity("ship", |_ctx, id: String| async move {
        println!("Shipping order {id}");
        Ok(format!("TRACK-{id}"))
    });
}

#[tokio::main]
async fn main() -> Result<()> {
    let client = Client::builder("http://localhost:8080")
        .token(Some("dev-token".to_string()))
        .build()?;
    if let Some(id) = std::env::args().nth(1) {
        let workflow_id = format!("order-{id}");
        client
            .start_workflow("order", "orders", &workflow_id, id)
            .await?;
        return Ok(());
    }
    let mut worker = Worker::new(client, "orders");
    register(&mut worker);
    worker.run().await
}
