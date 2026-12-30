use std::time::Duration;

use durable_workflow::{
    json, ActivityOptions, ActivityRetryPolicy, ChildWorkflowOptions, Client, Error,
    ParallelOperation, Result, Uuid, Value, Worker, WorkflowContext, WorkflowResultOptions,
};

async fn nested_parallel(ctx: WorkflowContext) -> Result<Value> {
    let results = ctx
        .join(vec![
            ParallelOperation::activity("trip.quote-flight", json!([])),
            ParallelOperation::group(vec![
                ParallelOperation::child_workflow(
                    "trip.quote-hotel",
                    ChildWorkflowOptions::new("trip-workers"),
                    json!([]),
                ),
                ParallelOperation::timer(Duration::from_secs(1)),
            ]),
        ])
        .await?;

    Ok(json!({"top_level_members": results.len()}))
}

async fn inspect_parallel_failure(ctx: WorkflowContext) -> Result<Value> {
    match nested_parallel(ctx).await {
        Ok(value) => Ok(value),
        Err(Error::ParallelFailed(failure)) => Ok(json!({
            "failed_member_path": failure.member_path,
            "completed_members": failure.completed.len(),
            "cause": failure.cause.to_string(),
        })),
        Err(error) => Err(error),
    }
}

async fn trip_saga(ctx: WorkflowContext) -> Result<Value> {
    let mut saga = ctx.saga();
    let outcome = async {
        let flight = ctx.activity("trip.reserve-flight", json!([])).await?;
        saga.add_compensation("trip.cancel-flight", json!([flight]))?;

        let hotel = ctx.activity("trip.reserve-hotel", json!([])).await?;
        saga.add_compensation("trip.cancel-hotel", json!([hotel]))?;

        ctx.throw_if_cancellation_requested()?;
        let once = ActivityOptions::new().retry_policy(ActivityRetryPolicy::new(1));
        ctx.activity_with_options("trip.charge", once, json!([]))
            .await?;
        Ok(json!({"status": "booked"}))
    }
    .await;

    // Replay and worker restart resume the next ordinary compensation command.
    // A compensation failure returns Error::SagaCompensationFailed with both
    // the initiating failure and the compensation failure.
    saga.finish(outcome).await
}

#[tokio::main]
async fn main() -> Result<()> {
    let client = Client::builder("http://localhost:8080")
        .token(Some("dev-token".to_string()))
        .build()?;
    let mut worker = Worker::new(client.clone(), "trip-workers");
    worker.register_workflow("trip.quote", |ctx, _| inspect_parallel_failure(ctx));
    worker.register_workflow("trip.book", |ctx, _| trip_saga(ctx));
    worker.register_workflow("trip.quote-hotel", |_, _| async { Ok(json!("hotel")) });
    for name in [
        "trip.quote-flight",
        "trip.reserve-flight",
        "trip.reserve-hotel",
        "trip.cancel-hotel",
        "trip.cancel-flight",
    ] {
        worker.register_activity(name, move |_, _| async move {
            println!("{name}");
            Ok(json!(name))
        });
    }
    // The payment is refused, so the saga cancels the hotel and the flight.
    worker.register_activity("trip.charge", |_, _| async {
        Err(Error::WorkerLoop("card refused".into()))
    });
    worker.register().await?;

    let run = async {
        for workflow in ["trip.quote", "trip.book"] {
            let id = format!("{workflow}-{}", Uuid::new_v4());
            let handle = client
                .start_workflow(workflow, "trip-workers", &id, json!([]))
                .await?;
            match handle.result(WorkflowResultOptions::new()).await {
                Ok(result) => println!("{workflow}: {result}"),
                Err(error) => println!("{workflow} failed: {error}"),
            }
        }
        Ok::<_, Error>(())
    };
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let working = worker.run_until(async { drop(stopped.await) });
    let (worked, ran) = tokio::join!(working, async {
        let ran = run.await;
        let _ = stop.send(());
        ran
    });
    worked.and(ran)
}
