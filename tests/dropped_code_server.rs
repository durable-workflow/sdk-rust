//! What a `Drop` in a workflow does on a running worker and a real Server.
//! Ordinary cargo tests leave this ignored.

use durable_workflow::{json, Client, Value, Worker, WorkflowContext, WorkflowHandle};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

const KINDS: [&str; 5] = ["plain", "panic", "local", "step", "retry"];

type Runs = Arc<Mutex<BTreeMap<String, usize>>>;

/// Holds a result once the workflow has it. Until then its `Drop` does what the
/// kind of the run says.
struct Guard {
    kind: String,
    context: WorkflowContext,
    runs: Runs,
    result: Option<Value>,
}

impl Drop for Guard {
    fn drop(&mut self) {
        if self.result.is_some() {
            return;
        }
        match self.kind.as_str() {
            "panic" | "local" => panic!("the result isn't there"),
            "step" => {
                let dropped = self.context.activity("step", json!(["dropped", "step"]));
                let _step = self.context.start(dropped);
                let _ = self.context.side_effect(|| {
                    *self
                        .runs
                        .lock()
                        .unwrap()
                        .entry("effect".into())
                        .or_default() += 1;
                });
            }
            _ => {}
        }
    }
}

/// Every run completes and runs each step once, also beside runs whose values
/// panic when they are dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an isolated Server"]
async fn a_drop_in_a_workflow_stops_no_run_and_repeats_no_step() {
    let client = Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()))
        .build()
        .unwrap();
    let queue = format!("rust-dropped-{}", durable_workflow::Uuid::new_v4());
    let runs = Runs::default();
    let mut worker = Worker::new(client.clone(), &queue);
    let counted = Arc::clone(&runs);
    worker.register_activity("step", move |_, input| {
        let name = format!(
            "{} {}",
            input[1].as_str().unwrap(),
            input[0].as_str().unwrap()
        );
        let mut runs = counted.lock().unwrap();
        let times = runs.entry(name.clone()).or_default();
        *times += 1;
        let fails = name.starts_with("retry") && name.ends_with("first") && *times < 3;
        async move {
            if fails {
                return Err(durable_workflow::Error::WorkerLoop("not yet".into()));
            }
            Ok(json!(name))
        }
    });
    let shared = Arc::clone(&runs);
    worker.register_workflow("dropped", move |ctx, input| {
        let runs = Arc::clone(&shared);
        async move {
            let (kind, id) = (input[0].as_str().unwrap().to_owned(), input[1].clone());
            let mut guard = Guard {
                kind: kind.clone(),
                context: ctx.clone(),
                runs,
                result: None,
            };
            if kind == "local" {
                ctx.local_activity("step", json!(["local", id])).await?;
            }
            loop {
                let once = durable_workflow::ActivityOptions::new()
                    .retry_policy(durable_workflow::ActivityRetryPolicy::new(1));
                let first = ctx.activity_with_options("step", once, json!(["first", id]));
                match first.await {
                    Ok(_) => break,
                    Err(_) if kind == "retry" => {}
                    Err(error) => return Err(error),
                }
            }
            ctx.sleep(Duration::from_secs(1)).await?;
            guard.result = Some(ctx.activity("step", json!(["second", id])).await?);
            Ok(json!("done"))
        }
    });

    let mut handles: Vec<WorkflowHandle> = Vec::new();
    for number in 0..3 {
        for kind in KINDS {
            let id = format!("{kind}-{number}-{queue}");
            let started = client.start_workflow("dropped", &queue, &id, json!([kind, id]));
            handles.push(started.await.unwrap());
        }
    }
    let finished = async {
        for handle in &handles {
            while handle.describe().await.unwrap().status.as_deref() != Some("completed") {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    };
    let mut open = true;
    worker
        .run_until(async {
            open = tokio::time::timeout(Duration::from_secs(40), finished)
                .await
                .is_err();
        })
        .await
        .unwrap();
    let runs = runs.lock().unwrap();
    assert!(!open, "a run stands still: {runs:#?}");
    for (name, times) in runs.iter() {
        let expected = if name.starts_with("retry") && name.ends_with("first") {
            3
        } else {
            1
        };
        assert_eq!(*times, expected, "{name}");
    }
    assert_eq!(runs.len(), handles.len() * 2 + 3, "{runs:#?}");
}
