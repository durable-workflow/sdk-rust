//! sdk-rust#520: the SDK behavior flag reader against a live Native Server.
//!
//! A flag author (another SDK, or the Native debug fixture) records
//! `SdkBehaviorFlagsActivated` while completing turn 1 of `sdkq.flags.timer`.
//! This worker then claims turn 2. With an unknown flag it must release the
//! claim as `unsupported_sdk_behavior_flag` before any workflow code runs, and
//! the run stays open for a compatible reader. Without a flag it completes
//! turn 2 with `"done"`.
//!
//! The run is prepared outside this test. Set `DURABLE_WORKFLOW_SERVER_URL`,
//! `DURABLE_WORKFLOW_AUTH_TOKEN`, `SDKQ_FLAGS_QUEUE`, `SDKQ_FLAGS_WORKFLOW_ID`,
//! `SDKQ_FLAGS_RUN_ID` and `SDKQ_FLAGS_EXPECT` (`released` or `completed`),
//! then run
//! `cargo test --test sdk_behavior_flags_server -- --ignored --nocapture`.
//!
//! `SDKQ_FLAGS_EXPORT` names an exported revision-3 history to check offline
//! instead: `SDKQ_FLAGS_EXPECT=completed` replays it, and
//! `SDKQ_FLAGS_EXPECT=unsupported:<flag>:<turn>` expects the typed refusal
//! before any workflow code runs, and `SDKQ_FLAGS_EXPECT=prefix` replays a
//! prefix that ends at the emitting turn.
use durable_workflow::{
    json,
    metrics::{MetricTags, MetricsRecorder},
    testing::{WorkflowEnvironment, WorkflowHistory},
    Client, Error, Value, Worker, WorkflowResultOptions,
};
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

const WORKFLOW_TYPE: &str = "sdkq.flags.timer";

#[derive(Default)]
struct Outcomes(Mutex<Vec<String>>);
impl MetricsRecorder for Outcomes {
    fn increment(&self, _name: &str, _value: u64, tags: &MetricTags) {
        if let Some(outcome) = tags.get("outcome") {
            if tags.get("task_kind").is_none_or(|kind| kind == "workflow") {
                self.0.lock().unwrap().push(outcome.clone());
            }
        }
    }
    fn record(&self, _name: &str, _value: f64, _tags: &MetricTags) {}
}

fn register(worker: &mut Worker, calls: Arc<AtomicUsize>) {
    worker.register_workflow(WORKFLOW_TYPE, move |ctx, _input| {
        let calls = Arc::clone(&calls);
        async move {
            calls.fetch_add(1, Ordering::SeqCst);
            ctx.sleep(Duration::from_secs(1)).await?;
            Ok(json!("done"))
        }
    });
}

fn env(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is required"))
}

#[tokio::test]
#[ignore = "requires a prepared run on a Native Server that advertises the reader"]
async fn flagged_turns_are_released_and_ordinary_turns_complete() {
    let expect = env("SDKQ_FLAGS_EXPECT");
    if let Ok(path) = std::env::var("SDKQ_FLAGS_EXPORT") {
        return offline(&path, &expect);
    }
    let client = Client::builder(env("DURABLE_WORKFLOW_SERVER_URL"))
        .token(Some(env("DURABLE_WORKFLOW_AUTH_TOKEN")))
        .build()
        .unwrap();
    let info = client.cluster_info().await.unwrap();
    eprintln!(
        "server {} reader {}",
        info["version"],
        info["worker_protocol"]["server_capabilities"]["sdk_behavior_flags_reader"]
    );
    let queue = env("SDKQ_FLAGS_QUEUE");
    let workflow_id = env("SDKQ_FLAGS_WORKFLOW_ID");
    let run_id = env("SDKQ_FLAGS_RUN_ID");
    let outcomes = Arc::new(Outcomes::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let mut worker = Worker::new(client.clone(), &queue)
        .worker_id(format!("{queue}-rust-reader"))
        .poll_timeout(Duration::from_secs(2))
        .metrics_recorder(outcomes.clone())
        .supported_patch_ids(&[])
        .unwrap();
    register(&mut worker, Arc::clone(&calls));
    worker.register().await.unwrap();

    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        worker.run_once().await.unwrap();
        let seen = outcomes.0.lock().unwrap().clone();
        let status = client
            .describe_workflow_run(&workflow_id, &run_id)
            .await
            .unwrap();
        let status = status.status.unwrap_or_default();
        let closed = status != "running" && status != "waiting";
        if expect == "released" && seen.iter().any(|outcome| outcome == "released") {
            assert_eq!(calls.load(Ordering::SeqCst), 0, "workflow code ran");
            assert!(!closed, "{status}");
            eprintln!(
                "released: workflow_id={workflow_id} run_id={run_id} outcomes={seen:?} status={status}"
            );
            break;
        }
        if expect == "completed" && closed {
            assert_eq!(status, "completed");
            assert!(calls.load(Ordering::SeqCst) > 0);
            eprintln!(
                "completed: workflow_id={workflow_id} run_id={run_id} outcomes={seen:?} calls={}",
                calls.load(Ordering::SeqCst)
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "{expect} not reached: outcomes={seen:?} status={status}"
        );
    }
    if expect == "completed" {
        let result = client
            .workflow_handle(&workflow_id, Some(run_id.clone()))
            .result(WorkflowResultOptions {
                timeout: Duration::from_secs(10),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(result, json!("done"));
    }
}

fn offline(path: &str, expect: &str) {
    let export: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let mut offline = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "offline");
    register(&mut offline, Arc::clone(&calls));
    let env = WorkflowEnvironment::from_worker(offline);
    let history = WorkflowHistory::from_tracked_export(export, &[]);
    if let Some(refusal) = expect.strip_prefix("unsupported:") {
        let (flag, turn) = refusal.rsplit_once(':').unwrap();
        match history {
            Err(Error::UnsupportedSdkBehaviorFlag {
                flag_id,
                turn_sequence,
            }) => {
                assert_eq!(flag_id, flag);
                assert_eq!(turn_sequence.to_string(), turn);
                eprintln!("offline refused {path}: {flag_id} at turn {turn_sequence}");
            }
            other => panic!("expected the typed refusal, got {:?}", other.map(|_| ())),
        }
    } else if expect == "prefix" {
        // A prefix ending at the emitting turn: the flag is not yet
        // effective, and turn 1 replays its timer without new commands.
        let replay = env.replay(&history.unwrap()).unwrap();
        assert!(!replay.completed);
        assert!(replay.commands.is_empty(), "{:?}", replay.commands);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        eprintln!("offline replayed the prefix {path}");
    } else {
        let replay = env.replay(&history.unwrap()).unwrap();
        assert!(replay.completed, "{:?}", replay.commands);
        eprintln!("offline replayed {path}: {:?}", replay.commands);
    }
    if expect.starts_with("unsupported") {
        assert_eq!(calls.load(Ordering::SeqCst), 0, "workflow code ran");
    }
}
