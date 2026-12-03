//! A minimal Laravel for Rust application that uses Durable Workflow: an order workflow whose
//! activity resolves a Laravel service, HTTP routes that start, signal and query it, and the
//! `durable-workflow:work` command. The integration tests and `examples/laravel_app.rs` share it.

use std::time::Duration;

use durable_workflow_laravel::prelude::{
    ActivityError, ActivityOptions, ActivityRetryPolicy, DurableWorkflow,
    DurableWorkflowServiceProvider, StartOptions, Value, Worker, durable_workflow, json,
    wait_condition,
};
use laravel::foundation::ApplicationBuilder;
use laravel::prelude::*;
use serde::{Deserialize, Serialize};

pub const ORDER_WORKFLOW: &str = "laravel.order";
pub const CHARGE_ACTIVITY: &str = "laravel.charge";
pub const NUMBERS_WORKFLOW: &str = "laravel.numbers";
const NUMBERS_ACTIVITY: &str = "laravel.json_numbers";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, laravel::validation::Validate)]
pub struct Order {
    pub id: u64,
    pub cents: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, laravel::validation::Validate)]
pub struct Approval {
    pub by: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Receipt {
    pub order_id: u64,
    pub charge: String,
    pub approval: Vec<Value>,
}

/// A Laravel service that the charge activity resolves from the container.
pub struct Payments {
    pub verb: &'static str,
}

/// The application's builder, as `main` and the tests use it.
pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(DurableWorkflowServiceProvider::new().worker(register));
        })
        .with_services(|services| {
            services.instance(Payments { verb: "charged" });
        })
        .with_routing(|routing, _| {
            routing.api(routes);
        })
}

fn routes(route: &mut Router) {
    route.post("/orders", store);
    route.post("/orders/{id}/approve", approve);
    route.get("/orders/{id}", show);
}

async fn store(
    workflows: Inject<DurableWorkflow>,
    Json(order): Json<Order>,
) -> laravel::Result<Json<Value>> {
    let workflow = workflows
        .start_with(
            ORDER_WORKFLOW,
            order.clone(),
            StartOptions::new().id(order_workflow_id(order.id)),
        )
        .await?;

    Ok(Json(json!({ "workflow_id": workflow.id() })))
}

async fn approve(
    workflows: Inject<DurableWorkflow>,
    Params(id): Params<String>,
    Json(approval): Json<Approval>,
) -> laravel::Result<StatusCode> {
    workflows.signal(&id, "approve", approval).await?;

    Ok(StatusCode::ACCEPTED)
}

async fn show(
    workflows: Inject<DurableWorkflow>,
    Params(id): Params<String>,
) -> laravel::Result<Json<Value>> {
    let status: String = workflows.query(&id, "status", ()).await?;

    Ok(Json(json!({ "workflow_id": id, "status": status })))
}

pub fn order_workflow_id(order_id: u64) -> String {
    format!("laravel-order-{order_id}")
}

fn register(mut worker: Worker, app: &Application) -> durable_workflow::Result<Worker> {
    worker.register_typed_workflow(ORDER_WORKFLOW, |ctx, order: Order| async move {
        let charge: String = ctx
            .activity_typed_with_options(
                CHARGE_ACTIVITY,
                ActivityOptions::new()
                    .retry_policy(ActivityRetryPolicy::new(1))
                    .start_to_close_timeout(Duration::from_secs(10)),
                order.clone(),
            )
            .await?;
        // The approval may arrive while the charge runs: wait on the recorded signals rather
        // than for the next delivery.
        let signals = ctx.clone();
        wait_condition!(ctx, "approved", move || Ok(!signals
            .signals("approve")?
            .is_empty()))
        .await?;
        let approval = ctx.signals("approve")?.remove(0);

        Ok(Receipt {
            order_id: order.id,
            charge,
            approval,
        })
    });
    worker.declare_workflow_signals(ORDER_WORKFLOW, &["approve"])?;
    worker.register_query(ORDER_WORKFLOW, "status", |ctx, _| async move {
        let approved = !ctx.signals("approve").is_empty();
        Ok(json!(if approved { "approved" } else { "waiting" }))
    });
    worker.register_update(ORDER_WORKFLOW, "note", |_ctx, note| async move { Ok(note) });

    worker.register_typed_workflow(NUMBERS_WORKFLOW, |ctx, (): ()| async move {
        ctx.activity_typed::<_, Value>(NUMBERS_ACTIVITY, ()).await
    });
    worker.register_typed_activity(NUMBERS_ACTIVITY, |_ctx, (): ()| async move {
        Ok(json!({"n": 0, "x": 1.5}))
    });

    let app = app.clone();
    worker.register_typed_activity(CHARGE_ACTIVITY, move |_ctx, order: Order| {
        let app = app.clone();
        async move {
            // SDK tasks run outside Laravel's context; `scope` gives the activity one.
            app.scope(async || {
                let payments = laravel::resolve::<Payments>().await?;
                laravel::Result::Ok(format!(
                    "{} {} cents for order {}",
                    payments.verb, order.cents, order.id
                ))
            })
            .await
            .map_err(|error: laravel::Error| {
                durable_workflow::Error::from(ActivityError::new("laravel", error.to_string()))
            })
        }
    });

    Ok(worker)
}
