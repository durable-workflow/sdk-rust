//! Conditions and messages against a live Server, with workers that stop and
//! start. Each worker replays the whole history, and must see the messages and
//! the time that the first run saw.
use durable_workflow::testing::{WorkflowEnvironment, WorkflowHistory};
use durable_workflow::{
    json, Client, ConditionWaitOptions, CooperativeCancellationOptions, Error, ParallelOperation,
    Value, Worker, WorkflowResultOptions,
};
use std::time::Duration;
use tokio::{sync::oneshot, task::JoinHandle, time::sleep};

mod condition_waits;
use condition_waits::{register, Differences, WORKFLOW_TYPE};

const CLEANUP: &str = "corpus.condition-cleanup";

fn client() -> Client {
    Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()))
        .build()
        .unwrap()
}

fn worker(client: Client, queue: &str) -> (Worker, Differences) {
    let mut worker = Worker::new(client, queue)
        .poll_timeout(Duration::from_millis(250))
        .cooperative_cancellation(true);
    let differences = register(&mut worker);
    worker.register_workflow(CLEANUP, |ctx, input| async move {
        let votes = || {
            let ctx = ctx.clone();
            let voted = move || Ok(!ctx.signals("vote")?.is_empty());
            ParallelOperation::condition(ConditionWaitOptions::new("voted", "v1"), voted)
        };
        let day = Duration::from_secs(86_400);
        let members = || vec![votes(), ParallelOperation::timer(day)];
        let stopped = match input[0].as_str().unwrap() {
            // The cancellation arrives while these are open.
            "race" => ctx.select(members()).await.map(|_| ()),
            "group" => ctx.parallel(members()).await.map(|_| ()),
            // The workflow has left them when the cancellation arrives.
            "after-race" => {
                ctx.select(members()).await?;
                ctx.sleep(day).await
            }
            "after-group" => {
                ctx.parallel(vec![
                    votes(),
                    ParallelOperation::timer(Duration::from_secs(1)),
                ])
                .await?;
                ctx.sleep(day).await
            }
            _ => ctx.sleep(day).await,
        };
        assert!(
            matches!(stopped, Err(Error::CooperativeCancellationRequested(_))),
            "{stopped:?}"
        );
        // A condition that is already true, reached after the request.
        let _shield = ctx.cancellation_shield()?;
        ctx.wait_condition(ConditionWaitOptions::new("held", "v1"), || Ok(true))
            .await?;
        ctx.activity("echo", json!(["release"])).await?;
        Ok(json!("released"))
    });
    worker.declare_workflow_signals(CLEANUP, &["vote"]).unwrap();
    (worker, differences)
}

struct Running {
    stop: oneshot::Sender<()>,
    task: JoinHandle<durable_workflow::Result<()>>,
    differences: Differences,
}

impl Running {
    fn start(queue: &str) -> Self {
        let (worker, differences) = worker(client(), queue);
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(async move {
            worker
                .run_until(async {
                    stopped.await.ok();
                })
                .await
        });
        Self {
            stop,
            task,
            differences,
        }
    }

    async fn stop(self) {
        self.stop.send(()).unwrap();
        self.task.await.unwrap().unwrap();
        let differences = self.differences.lock().unwrap();
        assert!(differences.is_empty(), "{differences:#?}");
    }
}

/// The run's notes without the time: label, value, votes and edits seen.
fn notes(result: &Value) -> Vec<Value> {
    let notes = result.as_array().unwrap();
    notes
        .iter()
        .map(|note| json!(note.as_array().unwrap()[..4]))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server 3.77.0 or later"]
async fn waits_go_on_across_workers_and_replay_the_same() {
    let client = client();
    let queue = format!("condition-waits-{}", durable_workflow::Uuid::new_v4());
    let id = |case: &str| format!("{queue}-{case}");
    let vote = |case: &str| {
        let (client, id) = (client.clone(), id(case));
        async move {
            client
                .signal_workflow(&id, "vote", json!(["v"]))
                .await
                .unwrap()
        }
    };
    let update = |case: &str, name: &'static str| {
        let handle = client.workflow_handle(id(case), None);
        tokio::spawn(async move { handle.update(name, json!([]), None).await })
    };
    let cases = [
        ("alone", json!(["alone"])),
        ("limit", json!(["alone", 6])),
        ("race", json!(["race"])),
        ("race-late", json!(["race", 5])),
        ("group", json!(["group"])),
        ("already", json!(["already", 4])),
        ("messages", json!(["messages"])),
        ("reads", json!(["reads", 3])),
        ("named", json!(["named", 4])),
        ("named-after", json!(["named", 4, true])),
        ("scope", json!(["scope"])),
    ];
    for (case, input) in &cases {
        client
            .start_workflow(WORKFLOW_TYPE, &queue, &id(case), input.clone())
            .await
            .unwrap();
    }

    // One vote for each: too few for most conditions.
    let first = Running::start(&queue);
    for (case, _) in &cases {
        first_wait(&client, &id(case)).await;
        vote(case).await;
    }
    sleep(Duration::from_millis(1500)).await;
    first.stop().await;

    // Timers fire and messages arrive while no worker runs.
    let edits = [update("messages", "edit"), update("messages", "edit")];
    for case in ["alone", "messages", "reads", "group"] {
        vote(case).await;
    }
    sleep(Duration::from_secs(4)).await;
    vote("race-late").await;

    let second = Running::start(&queue);
    let edited = update("group", "edit");
    let stopped = update("scope", "stop");
    sleep(Duration::from_secs(2)).await;
    vote("race").await;
    sleep(Duration::from_secs(1)).await;
    second.stop().await;
    for answer in edits.into_iter().chain([edited, stopped]) {
        answer.await.unwrap().expect("each update has its answer");
    }

    let third = Running::start(&queue);
    let last = |votes: u64, edits: u64| json!(["last", null, votes, edits]);
    let first = json!(["first", null, 0, 0]);
    for (case, expected) in [
        (
            "alone",
            vec![
                first.clone(),
                json!(["ended", "satisfied", 2, 0]),
                last(2, 0),
            ],
        ),
        (
            "limit",
            vec![
                first.clone(),
                json!(["ended", "timed_out", 1, 0]),
                last(1, 0),
            ],
        ),
        (
            "race",
            vec![
                json!(["won", "two", 2, 0]),
                json!(["one", null, 2, 0]),
                last(2, 0),
            ],
        ),
        // The vote came after the timer had ended the race, before the next step.
        (
            "race-late",
            vec![
                json!(["won", "late", 2, 0]),
                json!(["one", null, 2, 0]),
                last(2, 0),
            ],
        ),
        ("group", vec![json!(["all", null, 2, 1]), last(2, 1)]),
        (
            "messages",
            vec![first, json!(["all", null, 2, 2]), last(2, 2)],
        ),
        ("named", vec![json!(["vote", ["v"], 1, 0]), last(1, 0)]),
        (
            "named-after",
            vec![json!(["vote", ["v"], 1, 0]), last(1, 0)],
        ),
        ("scope", vec![json!(["ended", "stopped", 1, 0]), last(1, 0)]),
        (
            "already",
            vec![
                json!(["alone", null, 1, 0]),
                json!(["won", "one", 1, 0]),
                json!(["all", null, 1, 0]),
                last(1, 0),
            ],
        ),
    ] {
        let result = result(&client, &id(case)).await;
        assert_eq!(notes(&result), expected, "{case}");
    }
    let reads = result(&client, &id("reads")).await;
    assert_eq!(notes(&reads).last(), Some(&last(2, 0)));
    third.stop().await;
    for (case, _) in &cases {
        replay(&client, &queue, &id(case)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server 3.77.0 or later"]
async fn a_cancelled_run_cleans_up() {
    for case in ["sleep", "after-race", "after-group"] {
        cancel(case).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server 3.77.0 or later"]
async fn a_cancellation_ends_an_open_race_or_group() {
    for case in ["race", "group"] {
        cancel(case).await;
    }
}

/// Cancel a run while its workflow waits, and check that it cleaned up.
async fn cancel(case: &str) {
    let client = client();
    let queue = format!(
        "condition-cleanup-{case}-{}",
        durable_workflow::Uuid::new_v4()
    );
    let running = Running::start(&queue);
    let handle = client
        .start_workflow(CLEANUP, &queue, &queue, json!([case]))
        .await
        .unwrap();
    if case.starts_with("after") {
        handle.signal("vote", json!([])).await.unwrap();
    }
    sleep(Duration::from_millis(2500)).await;
    client
        .request_workflow_cancellation(&queue, CooperativeCancellationOptions::new())
        .await
        .unwrap();
    let ended = handle.result(WorkflowResultOptions::default()).await;
    assert!(
        matches!(ended, Err(Error::WorkflowCancelled(_))),
        "{case}: {ended:?}"
    );
    running.stop().await;
    let export = replay(&client, &queue, &queue).await;
    let released = export["history_events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|event| event["type"] == "ActivityCompleted")
        .count();
    assert_eq!(released, 1, "{case}");
}

/// Wait until the workflow waits for a timer or a condition.
async fn first_wait(client: &Client, id: &str) {
    let run = client.workflow_handle(id.to_owned(), None);
    let run = run.describe().await.unwrap().run_id.unwrap();
    for _ in 0..100 {
        let export = client.export_workflow_history(id, &run).await.unwrap();
        let mut events = export["history_events"].as_array().unwrap().iter();
        if events.any(|event| {
            event["type"] == "TimerScheduled" || event["type"] == "ConditionWaitOpened"
        }) {
            return;
        }
        sleep(Duration::from_millis(100)).await;
    }
    panic!("{id} waits for nothing after 10 s");
}

async fn result(client: &Client, id: &str) -> Value {
    let handle = client.workflow_handle(id.to_owned(), None);
    let result = handle.result(WorkflowResultOptions::default());
    tokio::time::timeout(Duration::from_secs(40), result)
        .await
        .unwrap_or_else(|_| panic!("{id} stands still"))
        .unwrap_or_else(|error| panic!("{id}: {error}"))
}

/// Replay the exported run without a Server.
async fn replay(client: &Client, queue: &str, id: &str) -> Value {
    let run = client
        .workflow_handle(id.to_owned(), None)
        .describe()
        .await
        .unwrap();
    let export = client
        .export_workflow_history(id, &run.run_id.unwrap())
        .await
        .unwrap();
    let history = WorkflowHistory::from_export(export.clone()).unwrap();
    let (worker, differences) = worker(Client::new("http://127.0.0.1:9").unwrap(), queue);
    let report = WorkflowEnvironment::from_worker(worker)
        .replay(&history)
        .unwrap();
    assert!(report.completed, "{id}: {report:?}");
    let differences = differences.lock().unwrap().clone();
    assert!(differences.is_empty(), "{id}: {differences:#?}");
    export
}
