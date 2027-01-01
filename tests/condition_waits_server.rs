//! Conditions and messages against a live Server, with workers that stop and
//! start. Each worker replays the whole history, and must see the messages and
//! the time that the first run saw.
use durable_workflow::jiff::Timestamp;
use durable_workflow::testing::{WorkflowEnvironment, WorkflowHistory};
use durable_workflow::{
    json, CancelOptions, ChildWorkflowOptions, Client, ConditionWaitOptions, Error,
    ParallelOperation, Value, Worker, WorkflowResultOptions,
};
use std::{collections::BTreeSet, sync::Mutex, time::Duration};
use tokio::{sync::oneshot, task::JoinHandle, time::sleep};

mod condition_waits;
use condition_waits::{register, Differences, HANDLES, THEN_CANCELLED, WORKFLOW_TYPE};

const CLEANUP: &str = "corpus.condition-cleanup";
const LOSERS: &str = "corpus.ended-losers";

/// The runs whose task a worker holds, because their condition is true, and
/// those whose cancellation is in, so that the worker goes on.
static HELD: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());
static CANCELLED: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());

fn client() -> Client {
    Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()))
        .build()
        .unwrap()
}

fn worker(client: Client, queue: &str) -> (Worker, Differences) {
    let mut worker = Worker::new(client, queue).poll_timeout(Duration::from_millis(250));
    let differences = register(&mut worker);
    worker.register_workflow(CLEANUP, |ctx, input| async move {
        let kind = input[0].as_str().unwrap().to_owned();
        let held = kind
            .starts_with("held")
            .then(|| input[1].as_str().unwrap().to_owned());
        let votes = || {
            let (ctx, held) = (ctx.clone(), held.clone());
            let voted = move || {
                let voted = !ctx.signals("vote")?.is_empty();
                if let Some(run) = held.clone().filter(|_| voted) {
                    HELD.lock().unwrap().insert(run.clone());
                    tokio::task::block_in_place(|| {
                        while !CANCELLED.lock().unwrap().contains(&run) {
                            std::thread::sleep(Duration::from_millis(50));
                        }
                    });
                }
                Ok(voted)
            };
            ParallelOperation::condition(ConditionWaitOptions::new("voted", "v1"), voted)
        };
        let day = Duration::from_secs(86_400);
        let members = || vec![votes(), ParallelOperation::timer(day)];
        let shielded = kind.starts_with("shielded");
        let scope = match shielded || kind.contains("scope") {
            true => ctx
                .cancellation_scope(shielded, kept)
                .await?
                .context()
                .clone(),
            false => ctx.clone(),
        };
        let stopped = match kind.as_str() {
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
            // The condition becomes true in the task during which the
            // cancellation arrives. It counts, and the next step is cancelled.
            "held-alone" | "held-scope" => {
                let options = ConditionWaitOptions::new("voted", "v1").timeout(day);
                let ParallelOperation::Condition { predicate, .. } = votes() else {
                    unreachable!()
                };
                scope.wait_condition(options, predicate).await?;
                scope.sleep(day).await
            }
            "held-race" | "held-scope-race" => {
                let won = scope.select(members()).await?;
                assert_eq!(won.index, 0);
                scope.sleep(day).await
            }
            // The shielded scope goes on. The cancellation ends the next step
            // outside.
            "shielded-race" | "shielded-group" => {
                let last = ParallelOperation::timer(Duration::from_secs(5));
                if kind == "shielded-race" {
                    scope.select(vec![votes(), last]).await?;
                } else {
                    let first = ParallelOperation::timer(Duration::from_secs(1));
                    scope.parallel(vec![first, last]).await?;
                }
                scope.activity("slow", json!([])).await?;
                ctx.sleep(day).await
            }
            _ => ctx.sleep(day).await,
        };
        assert!(
            matches!(&stopped, Err(error) if error.is_cancellation()),
            "{stopped:?}"
        );
        // A condition that is already true, reached after the request.
        let _shield = ctx.cancellation_shield()?;
        ctx.wait_condition(ConditionWaitOptions::new("held", "v1"), || Ok(true))
            .await?;
        ctx.activity("echo", json!(["release"])).await?;
        Ok(json!("released"))
    });
    worker
        .declare_workflow_signal::<Vec<Value>>(CLEANUP, "vote")
        .unwrap();
    worker.register_activity("slow", |_, input| async move {
        sleep(Duration::from_secs(3)).await;
        Ok(input)
    });
    worker.register_workflow("corpus.slow-child", |ctx, _| async move {
        ctx.sleep(Duration::from_secs(3)).await?;
        Ok(Value::Null)
    });
    let task_queue = queue.to_owned();
    worker.register_workflow(LOSERS, move |ctx, input| {
        let child = ChildWorkflowOptions::new(&task_queue);
        async move {
            let timer = |seconds| ParallelOperation::timer(Duration::from_secs(seconds));
            let members = match input[0].as_str().unwrap() {
                "activity" => vec![timer(1), ParallelOperation::activity("slow", json!([]))],
                "child" => vec![
                    timer(1),
                    ParallelOperation::child_workflow("corpus.slow-child", child, json!([])),
                ],
                _ => vec![ParallelOperation::activity("echo", json!([])), timer(3)],
            };
            let won = ctx.select(members).await?;
            ctx.sleep(Duration::from_secs(6)).await?;
            let refused = won.remaining()[0].cancel().await.is_err();
            ctx.activity("echo", json!(["after"])).await?;
            Ok(json!([won.index, refused]))
        }
    });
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
async fn a_condition_that_became_true_counts_before_a_cancellation() {
    for case in ["held-alone", "held-race", "held-scope", "held-scope-race"] {
        cancel(case).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server 3.77.0 or later"]
async fn a_race_or_group_in_a_shielded_scope_goes_on_after_a_cancellation() {
    for case in ["shielded-race", "shielded-group"] {
        cancel(case).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server 3.77.0 or later"]
async fn cancelling_a_loser_that_has_ended_sends_nothing() {
    let client = client();
    let queue = format!("ended-losers-{}", durable_workflow::Uuid::new_v4());
    let running = Running::start(&queue);
    let id = |case: &str| format!("{queue}-{case}");
    let cases = ["activity", "child", "timer"];
    for case in cases {
        client
            .start_workflow(LOSERS, &queue, &id(case), json!([case]))
            .await
            .unwrap();
    }
    for case in cases {
        // A child can't be cancelled like that, also when it has ended.
        let expected = json!([0, case == "child"]);
        assert_eq!(result(&client, &id(case)).await, expected, "{case}");
        let export = replay(&client, &queue, &id(case)).await;
        let events = export["history_events"].as_array().unwrap();
        assert!(
            events
                .iter()
                .all(|event| event["type"] != "SelectionOperationCancelled"),
            "{case}"
        );
    }
    running.stop().await;
}

/// A condition that lost waits anew with its whole limit, whenever its first one
/// passes. Any other member has its own result, and the workflow's time is then
/// the moment when it ended, or stays where it is if that is earlier.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_member_of_a_race_is_awaited_by_its_handle() {
    let client = client();
    let queue = format!("awaited-handles-{}", durable_workflow::Uuid::new_v4());
    let running = Running::start(&queue);
    // A name, the member, what becomes of it, its limit, the pause before the
    // await, the result, and how many waits history has.
    let cases = [
        ("passes", "condition", "loses", 5, Some(1), "timed_out", 2),
        ("passed", "condition", "loses", 2, Some(3), "timed_out", 2),
        ("true", "condition", "loses", 20, Some(3), "satisfied", 2),
        (
            "cancelled",
            "condition",
            "cancelled",
            2,
            Some(3),
            "cancelled",
            1,
        ),
        ("won", "condition", "wins", 30, None, "satisfied", 1),
        (
            "won-later",
            "condition",
            "wins",
            30,
            Some(1),
            "satisfied",
            1,
        ),
        ("won-by-limit", "condition", "wins", 1, None, "timed_out", 1),
        (
            "won-in-cleanup",
            "condition",
            "in-cleanup",
            30,
            None,
            "satisfied",
            1,
        ),
        (
            "won-before-cleanup",
            "condition",
            "before-cleanup",
            30,
            None,
            "satisfied",
            1,
        ),
        ("activity-late", "activity", "loses", 0, None, "ended", 0),
        (
            "activity-early",
            "activity",
            "loses",
            0,
            Some(4),
            "ended",
            0,
        ),
        ("child-late", "child", "loses", 0, None, "ended", 0),
        ("child-early", "child", "loses", 0, Some(4), "ended", 0),
        ("timer-late", "timer", "loses", 0, None, "ended", 0),
        ("timer-early", "timer", "loses", 0, Some(4), "ended", 0),
    ];
    let id = |case: &str| format!("{case}-{queue}");
    for (case, member, kind, limit, pause, ..) in cases {
        let (id, input) = (id(case), json!([member, kind, limit, pause, queue]));
        let started = client.start_workflow(HANDLES, &queue, &id, input);
        started.await.unwrap();
    }
    sleep(Duration::from_millis(2500)).await;
    for case in [
        "true",
        "won",
        "won-later",
        "won-in-cleanup",
        "won-before-cleanup",
    ] {
        let id = id(case);
        let voted = client.signal_workflow(&id, "vote", json!([]));
        voted.await.unwrap();
    }
    for (case, member, _, _, _, expected, waits) in cases {
        let id = id(case);
        let result = result(&client, &id).await;
        let export = replay(&client, &queue, &id).await;
        let events = export["history_events"].as_array().unwrap();
        let opened = events
            .iter()
            .filter(|event| event["type"] == "ConditionWaitOpened");
        assert_eq!(opened.count(), waits, "{id}");
        let notes = result.as_array().unwrap();
        let values = |note: &Value| note.as_array().unwrap().clone();
        let at = notes.iter().position(|note| note[0] == "awaited").unwrap();
        assert_eq!(notes[at][1], expected, "{id}: {notes:?}");
        let time = |value: &Value| value.as_str().unwrap().parse::<Timestamp>().unwrap();
        let (before, after) = (time(&notes[at - 1][4]), time(&notes[at][4]));
        assert!(before <= after, "{id}: {notes:?}");
        assert_eq!(
            values(&notes[at + 1])[1..],
            values(&notes[at])[1..],
            "{id}: awaited twice"
        );
        if case.starts_with("won") {
            assert_eq!(after, before, "{id}: the race had seen it: {notes:?}");
        }
        if member != "condition" {
            let ended = events.iter().find(|event| {
                let kind = event["type"].as_str().unwrap();
                event["payload"]["sequence"] == 1
                    && ["ActivityCompleted", "ChildRunCompleted", "TimerFired"].contains(&kind)
            });
            let ended = time(&ended.unwrap()["recorded_at"]);
            assert_eq!(after, before.max(ended), "{id}: {notes:?}");
        }
    }
    running.stop().await;
}

/// A cleanup awaits a condition that lost. If its scope was cancelled, also by
/// the run, it gets that cancellation again. After the run's own cancellation
/// it waits anew. A result that's already there stays.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_cleanup_awaits_a_condition_that_lost() {
    let client = client();
    let queue = format!("awaited-in-cleanup-{}", durable_workflow::Uuid::new_v4());
    let running = Running::start(&queue);
    // What happens, the limit, the result in the cleanup, and how many waits
    // history has.
    let cases = [
        ("scope-stops", 30, "scope cancelled", 2),
        ("scope-stops-beside", 30, "scope cancelled", 2),
        ("scope-stops-before", 30, "scope cancelled", 1),
        ("scope-stops-after", 2, "timed_out", 2),
        ("run-stops-scope", 30, "scope cancelled", 2),
        ("run-stops-scope-before", 30, "scope cancelled", 1),
        ("run-stops", 30, "satisfied", 3),
    ];
    let id = |kind: &str, shield: bool| format!("{kind}-{shield}-{queue}");
    for shield in [false, true] {
        for (kind, limit, ..) in cases {
            let input = json!(["condition", kind, limit, null, queue, shield]);
            let id = id(kind, shield);
            let started = client.start_workflow(HANDLES, &queue, &id, input);
            started.await.unwrap();
        }
    }
    sleep(Duration::from_millis(4000)).await;
    for shield in [false, true] {
        for (kind, ..) in cases {
            let handle = client.workflow_handle(id(kind, shield), None);
            if kind.starts_with("run") {
                handle.cancel(CancelOptions::new()).await.unwrap();
            } else {
                let stopped = handle.update("stop", json!([]), None).await;
                stopped.unwrap();
            }
        }
    }
    sleep(Duration::from_millis(1500)).await;
    for shield in [false, true] {
        for (kind, _, expected, waits) in cases {
            let id = id(kind, shield);
            let handle = client.workflow_handle(id.clone(), None);
            if kind == "run-stops" {
                handle.signal("vote", json!([])).await.unwrap();
            }
            let options = WorkflowResultOptions::new().timeout(Duration::from_secs(20));
            let ended = handle.result(options).await;
            let export = replay(&client, &queue, &id).await;
            let events = export["history_events"].as_array().unwrap();
            let count = |kind| events.iter().filter(|event| event["type"] == kind).count();
            assert_eq!(count("ConditionWaitOpened"), waits, "{id}");
            // The run's cancellation ends the step after its scope, too.
            let last = usize::from(!kind.starts_with("run-stops-scope"));
            assert_eq!(count("ActivityCompleted"), last, "{id}");
            match ended {
                // A run that was cancelled ends as cancelled after its cleanup.
                Err(Error::WorkflowCancelled(_)) if kind.starts_with("run") => {
                    let satisfied = usize::from(expected == "satisfied");
                    assert_eq!(count("ConditionWaitSatisfied"), satisfied, "{id}");
                }
                ended => {
                    let notes = ended.unwrap();
                    let notes = notes.as_array().unwrap();
                    for label in ["awaited", "again"] {
                        let note = notes.iter().find(|note| note[0] == label).unwrap();
                        assert_eq!(note[1], expected, "{id}: {notes:?}");
                    }
                }
            }
        }
    }
    running.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server 3.77.0 or later"]
async fn a_cancellation_ends_an_open_race_or_group() {
    for case in ["race", "group"] {
        cancel(case).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server 3.77.0 or later"]
async fn a_condition_ends_and_the_next_one_is_cancelled() {
    let client = client();
    let queue = format!(
        "condition-then-cancelled-{}",
        durable_workflow::Uuid::new_v4()
    );
    let running = Running::start(&queue);
    let handle = client
        .start_workflow(THEN_CANCELLED, &queue, &queue, json!([]))
        .await
        .unwrap();
    for _ in 0..2 {
        first_wait(&client, &queue).await;
        handle.signal("vote", json!([])).await.unwrap();
        sleep(Duration::from_secs(2)).await;
    }
    handle.cancel(CancelOptions::new()).await.unwrap();
    let ended = handle.result(WorkflowResultOptions::default()).await;
    assert!(
        matches!(ended, Err(Error::WorkflowCancelled(_))),
        "{ended:?}"
    );
    running.stop().await;
    let export = replay(&client, &queue, &queue).await;
    let events = export["history_events"].as_array().unwrap();
    let count = |kind| events.iter().filter(|event| event["type"] == kind).count();
    assert_eq!(count("ConditionWaitOpened"), 2);
    assert_eq!(count("ConditionWaitSatisfied"), 1);
    let delivered = events
        .iter()
        .find(|event| event["type"] == "CooperativeCancellationDelivered")
        .unwrap();
    assert_eq!(delivered["payload"]["call_kind"], "condition");
    assert_eq!(count("ActivityCompleted"), 2);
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
        .start_workflow(CLEANUP, &queue, &queue, json!([case, queue]))
        .await
        .unwrap();
    let held = case.starts_with("held");
    if held {
        first_wait(&client, &queue).await;
    }
    if held || case.starts_with("after") {
        handle.signal("vote", json!([])).await.unwrap();
    }
    if held {
        while !HELD.lock().unwrap().contains(&queue) {
            sleep(Duration::from_millis(50)).await;
        }
    } else {
        sleep(Duration::from_millis(2500)).await;
    }
    client
        .cancel_workflow(&queue, CancelOptions::new())
        .await
        .unwrap();
    CANCELLED.lock().unwrap().insert(queue.clone());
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
        .filter(|event| event["payload"]["activity_type"] == "echo")
        .count();
    assert_eq!(released, 1, "{case}");
    if held {
        let events = export["history_events"].as_array().unwrap();
        let position = |kind| events.iter().position(|event| event["type"] == kind);
        assert!(
            position("CooperativeCancellationRequested").unwrap()
                < position("ConditionWaitSatisfied").unwrap(),
            "{case}: the cancellation came too late for this test"
        );
    }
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

/// Opens a scope and keeps its handle for later code.
async fn kept(
    ctx: durable_workflow::WorkflowContext,
) -> durable_workflow::Result<durable_workflow::CancellationScope> {
    Ok(ctx.current_cancellation_scope().unwrap())
}
