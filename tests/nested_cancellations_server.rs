//! A workflow cancels a scope and awaits a step in it. The worker is lost when it asks for
//! that delivery, and the next one finds a cancellation from further out, too. Of the
//! requests that came before the step's end, the outermost one arrives at the step.

use durable_workflow::testing::{WorkflowEnvironment, WorkflowHistory};
use durable_workflow::{
    json, CancelOptions, Client, Error, Uuid, Value, WorkflowHandle, WorkflowResultOptions,
};
use futures_util::future::join_all;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{copy, AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::sleep;

mod replayed_steps;
use replayed_steps::{worker, NESTED};

/// When the other cancellations come.
#[derive(Clone, Copy, PartialEq)]
enum Then {
    /// After the step's end, for these scopes, by an update.
    Scopes(&'static [u64]),
    /// After the step's end, for the run.
    TheRun,
    /// Before the step's end, for the run.
    TheRunFirst,
}

fn server() -> String {
    std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap()
}

fn client(url: &str) -> Client {
    let token = std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").ok();
    Client::builder(url).token(token).build().unwrap()
}

/// The Server at another address. From the first preparation on, nothing gets through.
async fn until_a_delivery(lost: Arc<AtomicBool>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let server = server().trim_start_matches("http://").to_owned();
    tokio::spawn(async move {
        loop {
            let (worker, _) = listener.accept().await.unwrap();
            if lost.load(Ordering::SeqCst) {
                continue;
            }
            let server = TcpStream::connect(&server).await.unwrap();
            let (mut from_worker, mut to_worker) = worker.into_split();
            let (mut from_server, mut to_server) = server.into_split();
            tokio::spawn(async move { copy(&mut from_server, &mut to_worker).await });
            let lost = lost.clone();
            tokio::spawn(async move {
                let mut bytes = vec![0; 1 << 16];
                while let Ok(read @ 1..) = from_worker.read(&mut bytes).await {
                    let request = String::from_utf8_lossy(&bytes[..read]);
                    if request.contains("/cancellation-scopes/prepare") {
                        lost.store(true, Ordering::SeqCst);
                    }
                    if lost.load(Ordering::SeqCst)
                        || to_server.write_all(&bytes[..read]).await.is_err()
                    {
                        break;
                    }
                }
            });
        }
    });
    address
}

struct Run {
    client: Client,
    handle: WorkflowHandle,
    export: Value,
}

impl Run {
    async fn events(&mut self, kind: &str) -> Vec<(usize, Value)> {
        let (id, run) = (&self.handle.workflow_id, self.handle.run_id.as_ref());
        let export = self.client.export_workflow_history(id, run.unwrap()).await;
        self.export = export.unwrap();
        let events = self.export["history_events"].as_array().unwrap();
        let events = events.iter().cloned().enumerate();
        events.filter(|(_, event)| event["type"] == kind).collect()
    }

    async fn reaches(&mut self, kind: &str, count: usize) {
        for _ in 0..300 {
            if self.events(kind).await.len() >= count {
                return;
            }
            sleep(Duration::from_millis(100)).await;
        }
        panic!("no {kind}: {}", self.handle.workflow_id);
    }

    fn cancels(&self, scopes: &[u64]) {
        let (run, scopes) = (self.handle.clone(), json!(scopes));
        tokio::spawn(async move { run.update("cancel", scopes, None).await });
    }
}

/// Checks at which steps the cancellations of which scopes `arrive`, and returns what was wrong.
async fn one(step: &str, scopes: u64, shielded: bool, then: Then, arrive: &[u64]) -> String {
    let id = format!("{}-{scopes}-{}", step.replace(' ', "-"), Uuid::new_v4());
    let late = format!("{id}-late");
    let direct = client(&server());
    let lost = Arc::new(AtomicBool::new(false));
    let first = worker(client(&until_a_delivery(lost.clone()).await), &id);
    let first = tokio::spawn(async move {
        let _ = first.run_until(std::future::pending::<()>()).await;
    });
    let input = json!([step, scopes, shielded, late]);
    let started = direct.start_workflow(NESTED, &id, &id, input).await;
    let mut run = Run {
        client: direct.clone(),
        handle: started.unwrap(),
        export: Value::Null,
    };
    if step == "awaited activity" {
        run.reaches("ActivityScheduled", 1).await;
        sleep(Duration::from_secs(1)).await;
        run.cancels(&[scopes - 1]);
    }
    for _ in 0..200 {
        if lost.load(Ordering::SeqCst) {
            break;
        }
        sleep(Duration::from_millis(50)).await;
    }
    assert!(lost.load(Ordering::SeqCst), "{id}: no delivery");
    first.abort();
    if then == Then::TheRunFirst {
        run.handle.cancel(CancelOptions::new()).await.unwrap();
    }
    let mut result: Option<Result<Value, Error>> = None;
    let checks = async {
        let (end, count) = match step {
            "child" => ("ChildRunCompleted", 1),
            "timer" => ("TimerFired", 2),
            "group" => ("ActivityCompleted", 2),
            _ => ("ActivityCompleted", 1),
        };
        run.reaches(end, count).await;
        match then {
            Then::Scopes(scopes) => run.cancels(scopes),
            Then::TheRun => run
                .handle
                .cancel(CancelOptions::new())
                .await
                .map(drop)
                .unwrap(),
            Then::TheRunFirst => {}
        }
        let ends = async {
            let options = WorkflowResultOptions::new().timeout(Duration::from_secs(150));
            result = Some(run.handle.result(options).await);
        };
        worker(direct.clone(), &id).run_until(ends).await.unwrap();
    };
    worker(direct.clone(), &late)
        .run_until(checks)
        .await
        .unwrap();

    let result = result.unwrap();
    let expected = json!(vec!["the cancellation"; scopes.max(2) as usize]);
    let ended = match then {
        Then::Scopes(_) => result.as_ref().is_ok_and(|got| *got == expected),
        _ => matches!(result, Err(Error::WorkflowCancelled(_))),
    };
    let prepared = run.events("CancellationScopeDeliveryPrepared").await;
    if let Ok(directory) = std::env::var("DURABLE_WORKFLOW_NESTED_FIXTURE_DIR") {
        let bytes = serde_json::to_vec(&run.export).unwrap();
        std::fs::write(format!("{directory}/{id}.json"), bytes).unwrap();
    }
    // Both requests are open when the first delivery begins.
    let both = match (then, scopes) {
        (Then::TheRun | Then::TheRunFirst, _) => "CooperativeCancellationRequested",
        _ => "UpdateApplied",
    };
    let both = run.events(both).await.last().map(|(place, _)| *place);
    let in_order = both < prepared.first().map(|(place, _)| *place);
    let opened = run.events("CancellationScopeOpened").await;
    let scope = |event: &Value| {
        let same = |(_, opened): &(usize, Value)| {
            opened["payload"]["scope_id"] == event["payload"]["scope_id"]
        };
        opened.iter().position(same).unwrap() as u64
    };
    let delivered = run.events("CancellationScopeDelivered").await;
    let arrived: Vec<_> = delivered.iter().map(|(_, event)| scope(event)).collect();
    // The step comes right after the scopes.
    let first = delivered.first();
    let at_the_step = first.is_some_and(|(_, event)| event["payload"]["sequence"] == scopes + 1);
    let history = WorkflowHistory::from_export(run.export.clone()).unwrap();
    let offline = worker(Client::new("http://127.0.0.1:9").unwrap(), &id);
    let replay = WorkflowEnvironment::from_worker(offline).replay(&history);
    let replays = replay.as_ref().is_ok_and(|replay| replay.completed);
    println!("{id:.24}: {arrived:?}");
    if ended && in_order && at_the_step && replays && arrived == arrive {
        return String::new();
    }
    format!(
        "{id}: {arrived:?}, at the step: {at_the_step}, in order: {in_order}, replays: {replays}, {:.200}\n",
        format!("{result:?}")
    )
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn the_outermost_cancellation_before_a_steps_end_arrives_there() {
    use Then::{Scopes, TheRun, TheRunFirst};
    let mut runs = Vec::new();
    for step in [
        "activity",
        "child",
        "timer",
        "group",
        "abandoned activity",
        "awaited activity",
    ] {
        runs.push(one(step, 2, false, Scopes(&[0]), &[1, 0]));
        runs.push(one(step, 2, false, TheRun, &[1, 0]));
        runs.push(one(step, 1, false, TheRun, &[0]));
    }
    runs.push(one("activity", 3, false, Scopes(&[1, 0]), &[2, 0]));
    runs.push(one("activity", 3, false, TheRun, &[2, 0]));
    runs.push(one("activity", 2, true, Scopes(&[0]), &[1, 0]));
    runs.push(one("activity", 2, true, TheRun, &[1, 0]));
    runs.push(one("activity", 2, false, TheRunFirst, &[0]));
    runs.push(one("timer", 2, false, TheRunFirst, &[0]));
    let wrong = join_all(runs).await.concat();
    assert!(wrong.is_empty(), "{wrong}");
}
