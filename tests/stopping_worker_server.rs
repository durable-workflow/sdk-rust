//! A deployment: a worker is asked to stop while it runs a step, and a new worker starts.
//! What runs is finished by the old worker. Run against an isolated Server with
//! `DURABLE_WORKFLOW_SERVER_URL` and `DURABLE_WORKFLOW_AUTH_TOKEN`.

use durable_workflow::{
    json, Client, Error, Value, Worker, WorkflowHandle, WorkflowHistoryOptions,
    WorkflowResultOptions,
};
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::sync::{oneshot, Notify};

const WORK: Duration = Duration::from_secs(3);

struct Deployment {
    queue: String,
    client: Client,
    /// How often a handler has started, by both workers.
    starts: Arc<AtomicUsize>,
    started: Arc<Notify>,
}

impl Deployment {
    fn new() -> Self {
        let client = Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
            .token(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").ok())
            .build()
            .unwrap();
        Self {
            queue: format!("rust-stopping-{}", durable_workflow::Uuid::new_v4()),
            client,
            starts: Arc::default(),
            started: Arc::default(),
        }
    }

    /// Starts a worker whose handlers take `work` and return `name`.
    fn work(
        &self,
        name: &'static str,
        work: Duration,
    ) -> (
        oneshot::Sender<()>,
        tokio::task::JoinHandle<Result<(), Error>>,
    ) {
        let mut worker = Worker::new(self.client.clone(), &self.queue)
            .local_activities(true)
            .poll_timeout(Duration::from_secs(2));
        let (starts, started) = (self.starts.clone(), self.started.clone());
        let begin = move || {
            starts.fetch_add(1, Ordering::SeqCst);
            started.notify_one();
        };
        worker.register_workflow("stopping", |ctx, input: Value| async move {
            match input[0].as_str() {
                Some("local") => ctx.local_activity("held", json!([])).await,
                Some("two local") => {
                    ctx.local_activity("held", json!([])).await?;
                    ctx.local_activity("held", json!([])).await
                }
                Some("ordinary") => ctx.activity("held", json!([])).await,
                _ => {
                    ctx.wait_signal("finish").await?;
                    Ok(json!("finished"))
                }
            }
        });
        worker
            .declare_workflow_signals("stopping", &["finish"])
            .unwrap();
        let begins = begin.clone();
        worker.register_activity("held", move |ctx, _| {
            begins();
            async move {
                let ends = Instant::now() + work;
                while Instant::now() < ends {
                    ctx.heartbeat(json!({})).await?;
                    tokio::time::sleep(Duration::from_millis(500).min(work)).await;
                }
                Ok(json!(name))
            }
        });
        let begins = begin.clone();
        worker.register_query("stopping", "held", move |_, _| {
            begins();
            async move {
                tokio::time::sleep(work).await;
                Ok(json!(name))
            }
        });
        worker.register_update(
            "stopping",
            "held",
            |_, _| async move { Ok(json!("updated")) },
        );
        worker.register_update_validator("stopping", "held", move |_, _| {
            begin();
            std::thread::sleep(work);
            Ok(())
        });
        let (stop, stopped) = oneshot::channel::<()>();
        let running = tokio::spawn(async move {
            worker
                .run_until(async move {
                    let _ = stopped.await;
                })
                .await
        });
        (stop, running)
    }

    async fn start(&self, step: &str) -> WorkflowHandle {
        self.client
            .start_workflow("stopping", &self.queue, &self.queue, json!([step]))
            .await
            .unwrap()
    }

    async fn first_start(&self) {
        tokio::time::timeout(Duration::from_secs(20), self.started.notified())
            .await
            .expect("the step has to start");
    }

    async fn history(&self, handle: &WorkflowHandle) -> String {
        let run = handle.run_id.as_deref().unwrap();
        let options = WorkflowHistoryOptions::new();
        let page = self
            .client
            .get_workflow_history(&handle.workflow_id, run, options)
            .await
            .unwrap();
        let names: Vec<_> = page
            .events
            .into_iter()
            .map(|event| event.event_type)
            .collect();
        names.join(" ")
    }

    /// The names of the events that say that something was cancelled or failed.
    async fn failures(&self, handle: &WorkflowHandle) -> Vec<String> {
        let text = self.history(handle).await;
        [
            "ActivityCancelled",
            "ActivityFailed",
            "ActivityRetryScheduled",
            "ActivityTimedOut",
            "WorkflowFailed",
        ]
        .into_iter()
        .filter(|name| text.contains(name))
        .map(str::to_owned)
        .collect()
    }
}

async fn stops_during_an_activity(step: &str, starts: usize) {
    let deployment = Deployment::new();
    let (stop, old) = deployment.work("old", WORK);
    let handle = deployment.start(step).await;
    deployment.first_start().await;
    let asked = Instant::now();
    stop.send(()).unwrap();
    let (stop_new, new) = deployment.work("new", WORK);
    old.await.unwrap().unwrap();
    let took = asked.elapsed();
    let result = handle.result(WorkflowResultOptions::default()).await;
    assert_eq!(
        json!("old"),
        result.unwrap(),
        "{step}: the first run counts"
    );
    assert_eq!(starts, deployment.starts.load(Ordering::SeqCst), "{step}");
    assert!(took > WORK / 2, "{step}: the worker ended after {took:?}");
    assert_eq!(Vec::<String>::new(), deployment.failures(&handle).await);
    stop_new.send(()).unwrap();
    new.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires a published Durable Workflow Server"]
async fn a_stopping_worker_finishes_a_local_activity() {
    stops_during_an_activity("local", 1).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires a published Durable Workflow Server"]
async fn a_stopping_worker_finishes_an_ordinary_activity() {
    stops_during_an_activity("ordinary", 1).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires a published Durable Workflow Server"]
async fn a_stopping_worker_runs_the_next_local_activity_of_its_task() {
    stops_during_an_activity("two local", 2).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires a published Durable Workflow Server"]
async fn a_local_activity_that_takes_too_long_goes_to_the_next_worker() {
    let deployment = Deployment::new();
    let (stop, old) = deployment.work("old", Duration::from_secs(600));
    let handle = deployment.start("local").await;
    deployment.first_start().await;
    let asked = Instant::now();
    stop.send(()).unwrap();
    let (stop_new, new) = deployment.work("new", Duration::from_millis(100));
    old.await.unwrap().unwrap();
    let took = asked.elapsed();
    let result = handle.result(WorkflowResultOptions::default()).await;
    assert_eq!(json!("new"), result.unwrap());
    assert_eq!(2, deployment.starts.load(Ordering::SeqCst));
    assert!(
        (Duration::from_secs(20)..Duration::from_secs(30)).contains(&took),
        "the worker ended after {took:?}"
    );
    assert_eq!(Vec::<String>::new(), deployment.failures(&handle).await);
    stop_new.send(()).unwrap();
    new.await.unwrap().unwrap();
}

async fn stops_during(kind: &'static str) {
    let deployment = Deployment::new();
    let (stop, old) = deployment.work("old", WORK);
    let handle = deployment.start("wait").await;
    while !deployment
        .history(&handle)
        .await
        .contains("SignalWaitOpened")
    {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let asking = handle.clone();
    let answer = tokio::spawn(async move {
        match kind {
            "query" => asking.query("held", json!([])).await,
            _ => asking.update("held", json!([]), None).await,
        }
    });
    deployment.first_start().await;
    let asked = Instant::now();
    stop.send(()).unwrap();
    let (stop_new, new) = deployment.work("new", WORK);
    let answer = answer.await.unwrap();
    println!(
        "{kind}: {answer:?} after {:?}, {} starts",
        asked.elapsed(),
        deployment.starts.load(Ordering::SeqCst)
    );
    old.await.unwrap().unwrap();
    let answer = answer.unwrap_or_else(|error| panic!("{kind}: {error}"));
    assert!(
        answer
            .to_string()
            .contains(if kind == "query" { "old" } else { "updated" }),
        "{answer}"
    );
    assert_eq!(1, deployment.starts.load(Ordering::SeqCst), "{kind}");
    handle.signal("finish", json!([])).await.unwrap();
    stop_new.send(()).unwrap();
    new.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires a published Durable Workflow Server"]
async fn a_stopping_worker_answers_a_query() {
    stops_during("query").await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires a published Durable Workflow Server"]
async fn a_stopping_worker_checks_an_update() {
    stops_during("validator").await;
}
