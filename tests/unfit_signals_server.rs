//! A signal that the workflow can't read doesn't stop its run, against a live
//! Server (durable-workflow/server#2331).
#![cfg(feature = "payload-protection")]
use durable_workflow::payload_protection::PayloadProtection;
use durable_workflow::{
    json, Client, ConditionWaitOptions, Result, Value, Worker, WorkflowContext,
};
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::time::sleep;

const FLOW: &str = "tests.unfit";
const SECRET: &str = "not a number";

async fn read(ctx: WorkflowContext) -> Result<i64> {
    let (number,) = ctx.wait_signal_as::<(i64,)>("go").await?;
    Ok(number)
}

async fn flow(ctx: WorkflowContext, input: Value) -> Result<Value> {
    let number = match input[0].as_str().unwrap() {
        "wait" => Some(read(ctx.clone()).await?),
        "scope" => Some(ctx.cancellation_scope(false, read).await?),
        "condition" => {
            let reads = ctx.clone();
            let options = ConditionWaitOptions::new("got", "got-v1");
            ctx.wait_condition(options, move || {
                Ok(!reads.signals_as::<(i64,)>("go")?.is_empty())
            })
            .await?;
            Some(ctx.signals_as::<(i64,)>("go")?[0].0)
        }
        "asleep" => {
            ctx.sleep(Duration::from_secs(4)).await?;
            None
        }
        "timers" => {
            ctx.sleep(Duration::from_secs(4)).await?;
            ctx.sleep(Duration::from_secs(1)).await?;
            Some(read(ctx.clone()).await?)
        }
        body => {
            if body != "local" {
                ctx.sleep(Duration::from_secs(4)).await?;
            }
            ctx.local_activity("tests.charge", json!([])).await?;
            match body {
                "never" => None,
                _ => Some(read(ctx.clone()).await?),
            }
        }
    };
    Ok(json!(number))
}

/// A ring with one key. The same name with another byte is another key.
fn key(name: &str, byte: u8) -> Option<PayloadProtection> {
    Some(PayloadProtection::new([(name.into(), [byte; 32])], Some(name.into())).unwrap())
}

fn client(protection: Option<PayloadProtection>) -> Client {
    let client = Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()));
    match protection {
        Some(protection) => client.payload_protection(Arc::new(protection)),
        None => client,
    }
    .build()
    .unwrap()
}

/// The end of a run.
enum End {
    /// The signals were withdrawn, and then the run read 7.
    Read,
    /// Nothing reads the signal, and this many were withdrawn.
    Unread(usize),
    /// The run waits, and the signal stays.
    Waits,
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn the_run_goes_on_without_a_signal_that_it_cannot_read() {
    use End::*;
    let ours = || key("k1", 1);
    let forged = || key("k1", 2);
    let missing = || key("k2", 3);
    let wrong = || json!([SECRET]);
    let cases = [
        ("wait", "wait", vec![wrong()], None, None, Read),
        ("three times", "wait", vec![wrong(); 3], None, None, Read),
        ("no argument", "wait", vec![json!([])], None, None, Read),
        ("condition", "condition", vec![wrong()], None, None, Read),
        ("scope", "scope", vec![wrong(); 2], None, None, Read),
        ("local activity", "local", vec![wrong()], None, None, Read),
        // The first typed read comes behind a step that was recorded after the signal.
        ("read late", "late", vec![wrong()], None, None, Waits),
        // The declaration doesn't wait for a read. The Server can't check an encrypted signal.
        (
            "declared, read late",
            "timers",
            vec![wrong(); 2],
            ours(),
            ours(),
            Read,
        ),
        (
            "declared, never read",
            "asleep",
            vec![wrong()],
            ours(),
            ours(),
            Unread(1),
        ),
        (
            "declared, too many",
            "timers",
            vec![json!([5, 6])],
            ours(),
            ours(),
            Read,
        ),
        ("never read", "asleep", vec![wrong()], None, None, Unread(0)),
        ("encrypted", "wait", vec![wrong()], ours(), ours(), Read),
        ("plain", "wait", vec![json!([5])], ours(), None, Read),
        ("forged", "wait", vec![json!([5])], ours(), forged(), Read),
        (
            "key missing",
            "wait",
            vec![json!([5])],
            ours(),
            missing(),
            Waits,
        ),
        ("no keys", "wait", vec![json!([5])], None, ours(), Waits),
        (
            "plain, never read",
            "asleep",
            vec![json!([5])],
            ours(),
            None,
            Unread(1),
        ),
        (
            "key missing, never read",
            "asleep",
            vec![json!([5])],
            ours(),
            missing(),
            Unread(0),
        ),
    ];
    let mut faults = Vec::new();
    for (name, body, signals, worker_key, sender_key, end) in cases {
        let id = format!("unfit-{}", durable_workflow::Uuid::new_v4());
        let ours = client(worker_key);
        let sender = client(sender_key);
        let charged = Arc::new(AtomicUsize::new(0));
        let mut worker = Worker::new(ours.clone(), &id).poll_timeout(Duration::from_millis(500));
        worker.register_workflow(FLOW, flow);
        if name.starts_with("declared") {
            worker.declare_workflow_signal::<(i64,)>(FLOW, "go")
        } else {
            worker.declare_workflow_signal::<Vec<Value>>(FLOW, "go")
        }
        .unwrap();
        let count = charged.clone();
        worker.register_activity("tests.charge", move |_, _| {
            count.fetch_add(1, Ordering::SeqCst);
            async { Ok(Value::Null) }
        });
        worker.register().await.unwrap();
        let run = ours
            .start_workflow(FLOW, &id, &id, json!([body]))
            .await
            .unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let running = tokio::spawn(async move {
            worker
                .run_until(async {
                    let _ = stopped.await;
                })
                .await
        });
        sleep(Duration::from_secs(2)).await;
        for arguments in &signals {
            sender
                .signal_workflow(&id, "go", arguments.clone())
                .await
                .unwrap();
        }
        // The unfit ones end no wait, so the run is still there for this one.
        sleep(Duration::from_secs(5)).await;
        if matches!(end, Read) {
            ours.signal_workflow(&id, "go", json!([7])).await.unwrap();
        }
        let result = tokio::time::timeout(
            Duration::from_secs(if matches!(end, Waits) { 1 } else { 15 }),
            run.result(Default::default()),
        )
        .await;
        let result = result.ok().map(|result| result.unwrap());
        let _ = stop.send(());
        running.await.unwrap().unwrap();

        let run = ours.describe_workflow(&id).await.unwrap().run_id.unwrap();
        let export = client(None)
            .export_workflow_history(&id, &run)
            .await
            .unwrap();
        let events = export["history_events"].as_array().unwrap();
        let rejected: Vec<_> = events
            .iter()
            .filter(|event| event["type"] == "SignalRejected")
            .collect();
        let (wanted, withdrawn) = match end {
            Read => (Some(json!(7)), signals.len()),
            Unread(withdrawn) => (Some(Value::Null), withdrawn),
            Waits => (None, 0),
        };
        let charges = charged.load(Ordering::SeqCst);
        let once = usize::from(matches!(body, "local" | "late" | "never"));
        if result != wanted
            || rejected.len() != withdrawn
            || charges != once
            || json!(rejected).to_string().contains(SECRET)
        {
            let kinds: Vec<_> = events.iter().map(|event| &event["type"]).collect();
            faults.push(format!(
                "{name}: {result:?}, {charges} charges, rejected {}, {}",
                json!(rejected),
                json!(kinds)
            ));
        }
    }
    assert!(faults.is_empty(), "{}", faults.join("\n"));
}

#[tokio::test]
#[ignore = "requires an isolated Server"]
async fn the_sender_learns_that_a_signal_does_not_fit_its_declaration() {
    let id = format!("unfit-{}", durable_workflow::Uuid::new_v4());
    let client = client(None);
    let mut worker = Worker::new(client.clone(), &id).poll_timeout(Duration::from_millis(500));
    worker.register_workflow(FLOW, flow);
    worker
        .declare_workflow_signal::<(i64,)>(FLOW, "go")
        .unwrap();
    worker.register().await.unwrap();
    let run = client
        .start_workflow(FLOW, &id, &id, json!(["wait"]))
        .await
        .unwrap();
    for arguments in [
        json!([SECRET]),
        json!([]),
        json!([5, 6]),
        json!([null]),
        json!([1.5]),
    ] {
        let refused = client.signal_workflow(&id, "go", arguments.clone()).await;
        assert!(refused.is_err(), "{arguments}");
    }
    client.signal_workflow(&id, "go", json!([7])).await.unwrap();
    let run = run.result(Default::default());
    let result = tokio::select! {
        result = run => result.unwrap(),
        ended = worker.run_until(sleep(Duration::from_secs(20))) => panic!("{ended:?}"),
    };
    assert_eq!(result, json!(7));
}
