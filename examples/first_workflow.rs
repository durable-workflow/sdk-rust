use durable_workflow::{Client, Uuid, Worker, WorkflowResultOptions};

#[tokio::main]
async fn main() {
    // Show the worker's messages on the console.
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .init();
    if let Err(error) = run().await {
        eprintln!("{error}");
        std::process::exit(1);
    }
}

async fn run() -> durable_workflow::Result<()> {
    let client = Client::builder("http://localhost:8080")
        .token(Some("dev-token".to_string()))
        .build()?;
    let mut worker = Worker::new(client.clone(), "hello");

    // An activity does the work that can fail: it calls APIs, databases and so on.
    worker.register_typed_activity("hello.greet", |_ctx, name: String| async move {
        Ok(format!("Hello, {name}!"))
    });

    // A workflow awaits activities. The Server records every result, so a restarted
    // worker goes on where the workflow was.
    worker.register_typed_workflow("hello.workflow", |ctx, name: String| async move {
        let greeting: String = ctx.activity_typed("hello.greet", name).await?;
        Ok(greeting)
    });

    let workflow_id = format!("hello-{}", Uuid::new_v4());
    let run = client
        .start_workflow("hello.workflow", "hello", &workflow_id, "Durable Workflow")
        .await?;

    // Run the worker until the result is here.
    let mut result = None;
    worker
        .run_until(async {
            result = Some(
                run.result_typed::<String>(WorkflowResultOptions::new())
                    .await,
            );
        })
        .await?;
    if let Some(result) = result {
        println!("{}", result?);
    }
    Ok(())
}
