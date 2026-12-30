//! sdk-rust#611: `Client::repair_workflow` and `repair_workflow_run` against
//! an isolated native Server.
//!
//! A worker leases a workflow task and disappears. Once the lease has expired,
//! repair redispatches the task (`repair_dispatched`) and records
//! `RepairRequested`, and a new worker completes the run. Repair of a run that
//! can make progress answers `repair_not_needed`; a closed run is refused with
//! `run_not_active`, a run that continued as new with
//! `historical_run_command_rejected` on the selected-run route, and an unknown
//! workflow with `instance_not_found`.
//!
//! Start the Server with its maintenance loop off and a short workflow task
//! lease, so nothing but the test repairs the run:
//! `DW_RUST_MAINTENANCE_LOOP=0 DW_WORKFLOW_TASK_TIMEOUT=5`. Run with
//! `DURABLE_WORKFLOW_LOCAL_ISOLATED=1`,
//! `DURABLE_WORKFLOW_SERVER_URL=http://127.0.0.1:<port>` and
//! `DURABLE_WORKFLOW_AUTH_TOKEN`, then
//! `cargo test --test repair_server -- --ignored`.
use durable_workflow::{
    json, Client, Error, Value, Worker, WorkflowCommandKind, WorkflowResultOptions,
};
use std::time::Duration;

fn events<'a>(history: &'a Value, kind: &'a str) -> Vec<&'a Value> {
    history["history_events"]
        .as_array()
        .expect("exported history")
        .iter()
        .filter(|event| event["type"] == kind || event["event_type"] == kind)
        .collect()
}

fn rejection(error: Error) -> Box<durable_workflow::WorkflowCommandRejection> {
    match error {
        Error::WorkflowCommandRejected(rejection) => rejection,
        other => panic!("expected a typed repair rejection, got {other:?}"),
    }
}

#[tokio::test]
#[ignore = "requires an isolated native Server without its maintenance loop"]
async fn repair_redispatches_an_abandoned_task_and_types_every_refusal() {
    assert_eq!(
        std::env::var("DURABLE_WORKFLOW_LOCAL_ISOLATED").as_deref(),
        Ok("1")
    );
    let origin = std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap();
    let client = Client::builder(origin)
        .token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()))
        .build()
        .unwrap();
    let queue = format!("rust-repair-{}", durable_workflow::Uuid::new_v4());

    // A worker leases the first workflow task and never answers.
    let abandoned = client
        .start_workflow(
            "repair.wait",
            &queue,
            &format!("{queue}-abandoned"),
            json!([]),
        )
        .await
        .unwrap();
    client
        .register_worker(
            "rust-repair-vanished",
            &queue,
            vec!["repair.wait".into()],
            Vec::new(),
            1,
            1,
        )
        .await
        .unwrap();
    let leased = client
        .poll_workflow_task("rust-repair-vanished", &queue, Duration::from_secs(10))
        .await
        .unwrap()
        .expect("the abandoned task");
    assert_eq!(leased.run_id, abandoned.run_id);

    // While the lease is live there is nothing to repair.
    let early = abandoned.repair().await.unwrap();
    assert_eq!(early.command, WorkflowCommandKind::Repair);
    assert_eq!(
        early.command_status.as_deref(),
        Some("accepted"),
        "{:?}",
        early.raw
    );
    assert_eq!(
        early.outcome.as_deref(),
        Some("repair_not_needed"),
        "{:?}",
        early.raw
    );

    // After the lease expires, repair hands the task out again.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let repaired = loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let receipt = client
            .repair_workflow_run(&abandoned.workflow_id, abandoned.run_id.as_deref().unwrap())
            .await
            .unwrap();
        if receipt.outcome.as_deref() == Some("repair_dispatched") {
            break receipt;
        }
        assert_eq!(
            receipt.outcome.as_deref(),
            Some("repair_not_needed"),
            "{:?}",
            receipt.raw
        );
        assert!(
            tokio::time::Instant::now() < deadline,
            "the expired lease was never repaired"
        );
    };
    assert_eq!(repaired.run_id, abandoned.run_id);
    assert_eq!(repaired.workflow_id, abandoned.workflow_id);
    assert!(repaired.raw["command_id"].is_string(), "{:?}", repaired.raw);

    let mut worker = Worker::new(client.clone(), &queue).poll_timeout(Duration::from_millis(10));
    worker.register_workflow("repair.wait", |ctx, _input| async move {
        let args = ctx.wait_signal("release").await?;
        Ok(json!({"released_by": args}))
    });
    worker.register_workflow("repair.chain", |ctx, input| async move {
        if input[0] == 0 {
            return ctx.continue_as_new(json!([1]));
        }
        let args = ctx.wait_signal("release").await?;
        Ok(json!({"released_by": args}))
    });
    worker
        .declare_workflow_signal::<Vec<Value>>("repair.wait", "release")
        .unwrap();
    worker
        .declare_workflow_signal::<Vec<Value>>("repair.chain", "release")
        .unwrap();
    worker.register().await.unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(async move {
        worker
            .run_until(async {
                let _ = stopped.await;
            })
            .await
    });
    let options = WorkflowResultOptions::new().timeout(Duration::from_secs(60));

    // The repaired run continues on the new worker, and its history records
    // the repair that dispatched its task.
    abandoned
        .signal("release", json!(["operator"]))
        .await
        .unwrap();
    assert_eq!(
        abandoned.result(options).await.unwrap(),
        json!({"released_by": ["operator"]})
    );
    let history = client
        .export_workflow_history(&abandoned.workflow_id, abandoned.run_id.as_deref().unwrap())
        .await
        .unwrap();
    // Every accepted repair is recorded; only one dispatched a task.
    let repairs = events(&history, "RepairRequested");
    assert!(repairs.len() >= 2, "{history}");
    assert!(repairs
        .iter()
        .all(|event| event["payload"]["command_type"] == "repair"));
    let dispatched: Vec<_> = repairs
        .iter()
        .filter(|event| event["payload"]["outcome"] == "repair_dispatched")
        .collect();
    assert_eq!(dispatched.len(), 1, "{history}");
    assert_eq!(
        dispatched[0]["payload"]["workflow_command_id"],
        repaired.raw["command_id"]
    );
    assert_eq!(dispatched[0]["payload"]["task_type"], "workflow");

    // A closed run is refused, and the refusal is a recorded command.
    let closed = rejection(abandoned.repair().await.unwrap_err());
    assert_eq!(closed.command, WorkflowCommandKind::Repair);
    assert_eq!(closed.status, 409);
    assert_eq!(closed.reason, "run_not_active", "{:?}", closed.body);
    assert_eq!(closed.run_id, abandoned.run_id);
    assert_eq!(closed.body["outcome"], "rejected_not_active");
    assert!(closed.body["command_id"].is_string(), "{:?}", closed.body);

    // After continue-as-new, the first run is no longer current.
    let chain = client
        .start_workflow(
            "repair.chain",
            &queue,
            &format!("{queue}-chain"),
            json!([0]),
        )
        .await
        .unwrap();
    let successor = loop {
        let description = client.describe_workflow(&chain.workflow_id).await.unwrap();
        if description.run_id != chain.run_id {
            break description.run_id.unwrap();
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let historical = rejection(chain.repair_selected_run().await.unwrap_err());
    assert_eq!(historical.status, 409);
    assert_eq!(historical.reason, "historical_run_command_rejected");
    assert_eq!(historical.target_scope.as_deref(), Some("run"));
    let current = chain.repair().await.unwrap();
    assert_eq!(current.run_id.as_deref(), Some(successor.as_str()));
    client
        .signal_workflow(&chain.workflow_id, "release", json!(["chain"]))
        .await
        .unwrap();
    assert_eq!(
        client
            .workflow_handle(chain.workflow_id.clone(), None)
            .result(options)
            .await
            .unwrap(),
        json!({"released_by": ["chain"]})
    );

    // An unknown workflow.
    let missing = rejection(
        client
            .repair_workflow(&format!("{queue}-nobody"))
            .await
            .unwrap_err(),
    );
    assert_eq!(missing.status, 404);
    assert_eq!(missing.reason, "instance_not_found", "{:?}", missing.body);

    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(15), running)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    println!("PASS: repair redispatched an expired lease and recorded RepairRequested; repair_not_needed while the lease was live; run_not_active, historical_run_command_rejected and instance_not_found refusals");
}
