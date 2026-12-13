//! sdk-rust#522 / Server #1746: a Nexus call from workflow code against a
//! Server that does not list `start_service_operation` in its worker
//! `supported_workflow_task_commands`. Native Server through 3.55.0 does not.
//!
//! Before the fix the worker sent the command, Native refused every
//! completion with 422 `unsupported_workflow_command`, and the workflow task
//! was retried forever. Now an uncaught refusal fails the run once,
//! non-retryable, and a caught refusal lets the workflow take a fallback path.
//! Cold replays of both exported histories submit nothing new.
//!
//! Run against a published Native 3.55.0 with
//! `DURABLE_WORKFLOW_SERVER_URL=http://127.0.0.1:<port>` and
//! `DURABLE_WORKFLOW_AUTH_TOKEN`, then
//! `cargo test --test nexus_capability_gate_server -- --ignored --nocapture`.
use durable_workflow::{
    json, testing::WorkflowEnvironment, testing::WorkflowHistory, Client, Error, Value, Worker,
    WorkflowResultOptions,
};
use std::time::Duration;

const UNCAUGHT: &str = "corpus.nexus-unadvertised-uncaught";
const CAUGHT: &str = "corpus.nexus-unadvertised-caught";
const MESSAGE: &str = "service_operations_unavailable: the connected runtime did not advertise start_service_operation support.";

fn events<'a>(history: &'a Value, kind: &str) -> Vec<&'a Value> {
    history["history_events"]
        .as_array()
        .expect("exported history")
        .iter()
        .filter(|event| {
            let name = event["type"].as_str().or(event["event_type"].as_str());
            name.is_some_and(|name| {
                name == kind || (kind == "ServiceCall" && name.starts_with(kind))
            })
        })
        .collect()
}

fn register(worker: &mut Worker) {
    worker.register_workflow(UNCAUGHT, |ctx, _input| async move {
        let reply = ctx
            .call_nexus_service("billing", "invoices", "create", json!({"invoice": 42}))
            .await?;
        reply.result.deserialize::<Value>()
    });
    worker.register_workflow(CAUGHT, |ctx, _input| async move {
        match ctx
            .call_nexus_service("billing", "invoices", "create", json!({"invoice": 42}))
            .await
        {
            Err(Error::ServiceOperationsUnavailable) => {
                ctx.sleep(Duration::from_secs(1)).await?;
                Ok(json!("fallback"))
            }
            Ok(reply) => reply.result.deserialize::<Value>(),
            Err(error) => Err(error),
        }
    });
}

#[tokio::test]
#[ignore = "requires a Native Server that does not advertise start_service_operation"]
async fn unadvertised_nexus_calls_fail_once_or_fall_back() {
    let origin = std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap();
    let client = Client::builder(origin)
        .token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()))
        .build()
        .unwrap();
    let info = client.cluster_info().await.unwrap();
    let commands =
        &info["worker_protocol"]["server_capabilities"]["supported_workflow_task_commands"];
    assert!(commands.is_array(), "{info}");
    assert!(
        !commands
            .as_array()
            .unwrap()
            .iter()
            .any(|command| command == "start_service_operation"),
        "this test needs a Server without start_service_operation: {commands}"
    );
    eprintln!(
        "server version {} capabilities.nexus {}",
        info["version"], info["capabilities"]["nexus"]
    );

    let queue = format!("nexus-gate-{}", durable_workflow::Uuid::new_v4());
    let mut worker = Worker::new(client.clone(), &queue).poll_timeout(Duration::from_millis(10));
    register(&mut worker);
    worker.register().await.unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let mut running = tokio::spawn(async move {
        worker
            .run_until(async {
                let _ = stopped.await;
            })
            .await
    });
    let options = WorkflowResultOptions {
        timeout: Duration::from_secs(60),
        ..Default::default()
    };

    let uncaught = client
        .start_workflow(UNCAUGHT, &queue, &format!("{queue}-uncaught"), json!([]))
        .await
        .unwrap();
    let caught = client
        .start_workflow(CAUGHT, &queue, &format!("{queue}-caught"), json!([]))
        .await
        .unwrap();
    let failed = tokio::select! {
        result = uncaught.result(options.clone()) => result,
        exit = &mut running => panic!("worker stopped: {exit:?}"),
    };
    let failure = failed.expect_err("the uncaught refusal fails the run");
    assert!(failure.to_string().contains("ended as Failed"), "{failure}");
    let fallback = tokio::select! {
        result = caught.result(options.clone()) => result.unwrap(),
        exit = &mut running => panic!("worker stopped: {exit:?}"),
    };
    assert_eq!(fallback, json!("fallback"));

    // Let any retried task surface before reading the histories.
    tokio::time::sleep(Duration::from_secs(3)).await;
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(15), running)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    let mut offline = Worker::new(client.clone(), &queue);
    register(&mut offline);
    let env = WorkflowEnvironment::from_worker(offline).service_operations_supported(false);
    for (handle, workflow_type) in [(&uncaught, UNCAUGHT), (&caught, CAUGHT)] {
        let run_id = handle.run_id.as_deref().unwrap();
        eprintln!(
            "{workflow_type}: workflow_id={} run_id={run_id}",
            handle.workflow_id
        );
        let export = client
            .export_workflow_history(&handle.workflow_id, run_id)
            .await
            .unwrap();
        assert!(events(&export, "WorkflowTaskFailed").is_empty(), "{export}");
        assert!(events(&export, "ServiceCall").is_empty(), "{export}");
        if workflow_type == UNCAUGHT {
            let failures = events(&export, "WorkflowFailed");
            assert_eq!(failures.len(), 1, "{export}");
            let failure = failures[0].to_string();
            assert!(
                failure.contains("ServiceOperationsUnavailable"),
                "{failure}"
            );
            assert!(failure.contains(MESSAGE), "{failure}");
            assert!(events(&export, "WorkflowCompleted").is_empty());
        } else {
            assert_eq!(events(&export, "TimerScheduled").len(), 1, "{export}");
            assert_eq!(events(&export, "WorkflowCompleted").len(), 1, "{export}");
            assert!(events(&export, "WorkflowFailed").is_empty());
        }
        let history = WorkflowHistory::from_history(workflow_type, json!([]), export).unwrap();
        let replay = env.replay(&history).unwrap();
        assert!(replay.completed, "{workflow_type}: {:?}", replay.commands);
    }
}
