//! Payload protection against a live Server.
#![cfg(feature = "payload-protection")]
use base64::{engine::general_purpose::STANDARD, Engine as _};
use durable_workflow::payload_protection::PayloadProtection;
use durable_workflow::{
    json, ActivityError, ActivityOptions, ActivityRetryPolicy, AvroValue, Client,
    ConditionWaitOptions, Error, Value, Worker, WorkflowContext, WorkflowResultOptions,
    WorkflowStreamAppendItem,
};
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{TcpListener, TcpStream},
    time::{sleep, timeout},
};

const NAME: &str = "Ada Lovelace";

fn at(address: &str, protected: bool) -> Client {
    let client =
        Client::builder(address).token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()));
    if !protected {
        return client.build().unwrap();
    }
    let protection = PayloadProtection::new([("v1".into(), [7; 32])], Some("v1".into()))
        .unwrap()
        .allow_plaintext_reads();
    client
        .payload_protection(Arc::new(protection))
        .build()
        .unwrap()
}

fn server() -> String {
    std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap()
}

fn client() -> Client {
    at(&server(), true)
}

fn plain() -> Client {
    at(&server(), false)
}

/// Passes everything on to the Server and keeps what was sent.
async fn recorder() -> (String, Arc<Mutex<Vec<u8>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let sent = Arc::new(Mutex::new(Vec::new()));
    let record = sent.clone();
    tokio::spawn(async move {
        while let Ok((worker, _)) = listener.accept().await {
            let record = record.clone();
            tokio::spawn(async move {
                let host = server().replace("http://", "");
                let host = host.trim_end_matches('/');
                let (mut answers, mut requests) =
                    TcpStream::connect(host).await.unwrap().into_split();
                let (mut from, mut to) = worker.into_split();
                tokio::spawn(async move { tokio::io::copy(&mut answers, &mut to).await });
                let mut part = vec![0; 65536];
                while let Ok(length @ 1..) = from.read(&mut part).await {
                    record.lock().unwrap().extend(&part[..length]);
                    if requests.write_all(&part[..length]).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    (address, sent)
}

/// Handles every error, so it would go on if it saw one.
async fn uncovered(ctx: WorkflowContext, input: Value) -> durable_workflow::Result<Value> {
    ctx.activity("work", json!([NAME])).await?;
    let place = if input[1] == true {
        ctx.cancellation_scope(false, kept).await?.context().clone()
    } else {
        ctx.clone()
    };
    let went_on = match input[0].as_str().unwrap() {
        "local" => place.local_activity("work", json!([NAME])).await.is_ok(),
        "stream" => {
            let item = WorkflowStreamAppendItem::new(NAME)?;
            place.append_workflow_stream("log", &[item], None).is_ok()
        }
        "read" => place.message_stream("inbox")?.receive(1).await.is_ok(),
        "signal" => place
            .signal_external_workflow("nobody", "stop", json!([NAME]))
            .await
            .is_ok(),
        _ => place
            .call_nexus_service("nowhere", "service", "stop", json!([NAME]))
            .await
            .is_ok(),
    };
    Ok(json!([went_on]))
}

/// What a worker without protection did stays as it is when it's turned on.
async fn before(ctx: WorkflowContext, _: Value) -> durable_workflow::Result<Value> {
    ctx.side_effect(|| 1)?;
    ctx.local_activity("work", json!([1])).await?;
    ctx.signal_external_workflow("nobody", "stop", json!([1]))
        .await?;
    let _missing = ctx
        .call_nexus_service("nowhere", "service", "stop", json!([1]))
        .await;
    ctx.append_workflow_stream("log", &[WorkflowStreamAppendItem::new(1)?], None)?;
    let inbox = ctx.message_stream("inbox")?;
    inbox.receive_one().await?;
    let scope = ctx.cancellation_scope(false, kept).await?;
    scope.cancel(Some("too slow"))?;
    let stopped = scope.context().sleep(Duration::from_secs(600)).await;
    ctx.close_workflow_stream("log", None)?;
    let sent = ctx.wait_signal("go").await?;
    let last = inbox.receive_one().await?;
    ctx.activity("work", json!([1])).await?;
    Ok(json!([stopped.is_err(), sent, last.position]))
}

/// Whether the text stands in `value`, also inside an encoded payload.
fn holds(value: &Value, text: &str) -> bool {
    match value {
        Value::String(string) => {
            let bytes = STANDARD.decode(string).unwrap_or_default();
            let within = |bytes: &[u8]| {
                bytes
                    .windows(text.len())
                    .any(|part| part == text.as_bytes())
            };
            within(string.as_bytes()) || within(&bytes)
        }
        Value::Array(values) => values.iter().any(|value| holds(value, text)),
        Value::Object(fields) => fields.values().any(|value| holds(value, text)),
        _ => false,
    }
}

/// Cancels its own scope with a reason, then waits for two updates. The side
/// effect and the activity leave the worker before the scope opens.
async fn named(ctx: WorkflowContext, _: Value) -> durable_workflow::Result<Value> {
    ctx.side_effect(|| NAME.to_owned())?;
    let _open = ctx.start(ctx.activity("work", json!([NAME])));
    let scope = ctx.cancellation_scope(false, kept).await?;
    scope.cancel(Some(NAME))?;
    let stopped = scope.context().sleep(Duration::from_secs(600)).await;
    let reads = ctx.clone();
    ctx.wait_condition(ConditionWaitOptions::new("changed", "v1"), move || {
        Ok(reads.updates("change")?.len() == 2)
    })
    .await?;
    Ok(json!({"stopped": stopped.is_err(), "name": NAME}))
}

fn worker(client: Client, queue: &str) -> Worker {
    let mut worker = Worker::new(client, queue).poll_timeout(Duration::from_millis(500));
    worker.register_activity("work", |_, _| async { Ok(json!(NAME)) });
    worker.register_workflow("uncovered", uncovered);
    worker.register_workflow("before", before);
    worker
        .declare_workflow_signal::<Vec<Value>>("before", "go")
        .unwrap();
    worker.register_workflow("named", named);
    worker.register_query("named", "state", |_, input| async move {
        Ok(json!({"asked": input, "name": NAME}))
    });
    worker.register_update("named", "change", |_, input| async move {
        Ok(json!({"changed": input, "name": NAME}))
    });
    worker
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn values_come_back_only_encrypted_and_uncovered_steps_end_the_run() {
    let client = client();
    let queue = format!("protected-{}", durable_workflow::Uuid::new_v4());
    let result = |handle: durable_workflow::WorkflowHandle| async move {
        timeout(
            Duration::from_secs(15),
            handle.result(WorkflowResultOptions::default()),
        )
        .await
        .expect("the run stands still")
    };

    // The first run starts before its queue has a worker, so the Server doesn't
    // know the workflow's queries and updates then.
    let mut ids: Vec<_> = ["early", "late"]
        .map(|name| format!("{name}-{queue}"))
        .into();
    let start = |id: String| {
        let (client, queue) = (client.clone(), queue.clone());
        async move {
            client
                .start_workflow("named", &queue, &id, json!([NAME]))
                .await
        }
    };
    let early = start(ids[0].clone()).await.unwrap();
    let running = {
        let worker = worker(client.clone(), &queue);
        tokio::spawn(async move { worker.run_until(sleep(Duration::from_secs(48))).await })
    };
    sleep(Duration::from_secs(1)).await;
    let late = start(ids[1].clone()).await.unwrap();
    for run in [early, late] {
        sleep(Duration::from_secs(3)).await;
        let answer = run.query("state", json!([1])).await.unwrap();
        assert_eq!(answer, json!({"asked": [1], "name": NAME}));
        let changed = json!({"changed": [2], "name": NAME});
        let receipt = run
            .update_receipt("change", json!([2]), Some("change-one"))
            .await
            .unwrap();
        println!("receipt {receipt}");
        assert_eq!(
            receipt["result"],
            json!({"$type": "protected", "version": 1})
        );
        let waited = run.update("change", json!([2]), Some("change-two")).await;
        assert_eq!(waited.unwrap(), changed);
        let update = receipt["update_id"].as_str().unwrap();
        assert_eq!(run.update_outcome(update, None).await.unwrap(), changed);
        let ended = result(run).await.unwrap();
        assert_eq!(ended, json!({"stopped": true, "name": NAME}));
    }

    for (step, steps) in [
        ("local", "local activities"),
        ("signal", "signals to other workflows"),
        ("nexus", "Nexus operations"),
        ("stream", "workflow streams"),
        ("read", "message streams"),
    ] {
        for in_scope in [false, true] {
            let id = format!("{step}-{in_scope}-{queue}");
            let run = client
                .start_workflow("uncovered", &queue, &id, json!([step, in_scope]))
                .await
                .unwrap();
            let Err(Error::WorkflowFailed(failed)) = result(run).await else {
                panic!("{step} {in_scope}: the run has to fail");
            };
            let message = failed.message.unwrap();
            println!("{step} {in_scope}: {message}");
            let wanted = format!("Payload protection doesn't cover {steps}, so this workflow");
            assert!(message.starts_with(&wanted), "{message}");
            ids.push(id);
        }
    }
    running.await.unwrap().unwrap();

    for id in ids {
        let run = client.describe_workflow(&id).await.unwrap().run_id.unwrap();
        let export = client.export_workflow_history(&id, &run).await.unwrap();
        let kinds: Vec<_> = export["history_events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|event| event["type"].clone())
            .collect();
        println!("{id}: {}", json!(kinds));
        assert!(!holds(&export, NAME), "{id}");
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_run_goes_on_when_protection_is_turned_on() {
    let queue = format!("before-{}", durable_workflow::Uuid::new_v4());
    let plain = plain();
    let id = format!("run-{queue}");
    plain
        .start_workflow("before", &queue, &id, json!([1]))
        .await
        .unwrap();
    let append = |key: &'static str| plain.append_message_stream(&id, "inbox", key, json!([key]));
    append("one").await.unwrap();
    worker(plain.clone(), &queue)
        .run_until(sleep(Duration::from_secs(6)))
        .await
        .unwrap();
    let run = plain.describe_workflow(&id).await.unwrap().run_id.unwrap();
    let kinds = |export: &Value| -> Vec<Value> {
        let events = export["history_events"].as_array().unwrap();
        events.iter().map(|event| event["type"].clone()).collect()
    };
    let export = plain.export_workflow_history(&id, &run).await.unwrap();
    println!("before: {}", json!(kinds(&export)));
    assert_eq!(kinds(&export).last().unwrap(), "SignalWaitOpened");
    let recorded = kinds(&export).len();

    let client = client();
    // Reads on in the stream, and is replaced while it waits there.
    client
        .signal_workflow(&id, "go", json!([NAME]))
        .await
        .unwrap();
    for message in [None, Some("two")] {
        if let Some(message) = message {
            append(message).await.unwrap();
        }
        worker(client.clone(), &queue)
            .run_until(sleep(Duration::from_secs(5)))
            .await
            .unwrap();
    }
    let export = plain.export_workflow_history(&id, &run).await.unwrap();
    println!("after: {}", json!(kinds(&export)));
    assert_eq!(kinds(&export).last().unwrap(), "WorkflowCompleted");
    let later = json!(export["history_events"].as_array().unwrap()[recorded..]);
    assert!(!holds(&later, NAME));
    let ended = client.workflow_handle(&id, None);
    let ended = ended.result(WorkflowResultOptions::default()).await;
    println!("result {}", ended.unwrap());
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn details_stay_in_the_worker() {
    let queue = format!("details-{}", durable_workflow::Uuid::new_v4());
    let details = || AvroValue::String(NAME.into());
    let build = |client: Client| {
        let mut worker = Worker::new(client, &queue).poll_timeout(Duration::from_millis(500));
        let attempts = Arc::new(AtomicUsize::new(0));
        let count = attempts.clone();
        worker.register_activity("fails", move |ctx, input| {
            let attempt = count.fetch_add(1, Ordering::SeqCst);
            async move {
                match input[0].as_str().unwrap() {
                    "panics" => panic!("{NAME} panics"),
                    "heartbeat" => {
                        ctx.heartbeat(json!({"name": NAME})).await?;
                        match (attempt, ctx.last_heartbeat_details()) {
                            (0, _) => Err(ActivityError::new("Interrupted", "again").into()),
                            (_, Err(_)) => Ok(json!("done")),
                            (_, Ok(details)) => panic!("{details:?}"),
                        }
                    }
                    _ => {
                        let failure = ActivityError::new("Declined", "no").non_retryable(true);
                        Err(failure.with_details(details()).into())
                    }
                }
            }
        });
        worker.register_workflow("fails", move |ctx, input| async move {
            if input[0] == "workflow" {
                let failure = ActivityError::new("Declined", "no");
                return Err(failure.with_details(details()).into());
            }
            let options = ActivityOptions::new().retry_policy(
                ActivityRetryPolicy::new(3).backoff_intervals([Duration::from_secs(1)]),
            );
            ctx.activity_with_options("fails", options, input).await
        });
        (worker, attempts)
    };
    let client = client();
    let mut ids = Vec::new();
    let (worker, attempts) = build(client.clone());
    let running =
        tokio::spawn(async move { worker.run_until(sleep(Duration::from_secs(40))).await });
    sleep(Duration::from_secs(1)).await;
    for (kind, wanted_attempts, wanted) in [
        ("details", 1, "stays in the worker"),
        ("panics", 3, ""),
        ("workflow", 0, "stays in the worker"),
    ] {
        let id = format!("{kind}-{queue}");
        let before = attempts.load(Ordering::SeqCst);
        let run = client
            .start_workflow("fails", &queue, &id, json!([kind]))
            .await
            .unwrap();
        let ended = run.result(WorkflowResultOptions::new().timeout(Duration::from_secs(15)));
        let ended = ended.await;
        let Err(Error::WorkflowFailed(failed)) = ended else {
            panic!("{kind}: {ended:?}");
        };
        let message = failed.message.unwrap();
        let attempts = attempts.load(Ordering::SeqCst) - before;
        println!("{kind}: {attempts} attempts, {message}");
        assert!(message.contains(wanted), "{kind}: {message}");
        assert_eq!(attempts, wanted_attempts, "{kind}");
        ids.push(id);
    }
    attempts.store(0, Ordering::SeqCst);
    let id = format!("heartbeat-{queue}");
    let run = client.start_workflow("fails", &queue, &id, json!(["heartbeat"]));
    let run = run.await.unwrap();
    let ended = run.result(WorkflowResultOptions::new().timeout(Duration::from_secs(9)));
    assert_eq!(ended.await.unwrap(), json!("done"));
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    ids.push(id);
    running.await.unwrap().unwrap();
    for id in ids {
        let run = client.describe_workflow(&id).await.unwrap().run_id.unwrap();
        let export = client.export_workflow_history(&id, &run).await.unwrap();
        assert!(!holds(&export, NAME), "{id}");
    }
}

/// Fails in the given way with an error that quotes `name`.
fn fails(way: &str, name: &str) -> durable_workflow::Result<Value> {
    match way {
        "panic" => panic!("{name} panicked"),
        "value" => Ok(json!(serde_json::from_value::<u32>(json!(name))?)),
        _ => Err(ActivityError::new("Declined", format!("{name} declined"))
            .non_retryable(true)
            .into()),
    }
}

/// On every route, with an error, a panic and a value of the wrong type. What
/// the worker sends holds the text only without protection.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn the_text_of_errors_stays_in_the_worker() {
    for protected in [true, false] {
        let client = at(&server(), protected);
        let (address, sent) = recorder().await;
        let queue = format!("errors-{protected}-{}", durable_workflow::Uuid::new_v4());
        let mut worker =
            Worker::new(at(&address, protected), &queue).poll_timeout(Duration::from_millis(500));
        let fail = |input: &Value| fails(input[1].as_str().unwrap(), input[2].as_str().unwrap());
        worker.register_activity("fails", move |_, input| async move { fail(&input) });
        worker.register_activity("names", |_, input| async move { Ok(input[2].clone()) });
        worker.register_workflow("fails", move |ctx, input| async move {
            match input[0].as_str().unwrap() {
                "activity" => ctx.activity("fails", input).await,
                "workflow" => fail(&input),
                "result" => Ok(json!(ctx.activity_typed::<_, u32>("names", input).await?)),
                _ => {
                    ctx.sleep(Duration::from_secs(600)).await?;
                    Ok(input)
                }
            }
        });
        worker.register_query(
            "fails",
            "query",
            move |_, input| async move { fail(&input) },
        );
        worker.register_update(
            "fails",
            "update",
            move |_, input| async move { fail(&input) },
        );
        worker.register_update("fails", "check", |_, _| async move { Ok(json!(null)) });
        worker.register_update_validator("fails", "check", move |_, input| {
            fail(&input)
                .map(drop)
                .map_err(|error| durable_workflow::UpdateRejection::new(error.to_string()))
        });
        let running =
            tokio::spawn(async move { worker.run_until(sleep(Duration::from_secs(45))).await });

        let mut cases = vec![("result", "value")];
        for route in ["activity", "workflow", "query", "update", "check"] {
            cases.extend([(route, "error"), (route, "panic"), (route, "value")]);
        }
        for (route, way) in &cases {
            let id = format!("{route}-{way}-{queue}");
            let input = json!([route, way, format!("{NAME} {route} {way}")]);
            client
                .start_workflow("fails", &queue, &id, input.clone())
                .await
                .unwrap();
            let asked = async {
                match *route {
                    "query" => client.query_workflow(&id, "query", input).await.map(drop),
                    "update" | "check" => client
                        .update_workflow(&id, *route, input, None)
                        .await
                        .map(drop),
                    _ => Ok(()),
                }
            };
            // After a panic in an update, its task is tried again and again.
            if let Ok(answer) = timeout(Duration::from_secs(3), asked).await {
                let failed = !matches!(*route, "query" | "update" | "check");
                assert_eq!(answer.is_ok(), failed, "{route}, {way}: {answer:?}");
            }
        }
        running.await.unwrap().unwrap();
        let sent = String::from_utf8_lossy(&sent.lock().unwrap()).into_owned();
        for (route, way) in cases {
            // The panic of a validator is never quoted.
            let quoted = !protected && (route, way) != ("check", "panic");
            let name = format!("{NAME} {route} {way}");
            assert_eq!(
                sent.contains(&name),
                quoted,
                "{name}, protected {protected}"
            );
        }
    }
}

/// Opens a scope and keeps its handle for later code.
async fn kept(
    ctx: durable_workflow::WorkflowContext,
) -> durable_workflow::Result<durable_workflow::CancellationScope> {
    Ok(ctx.current_cancellation_scope().unwrap())
}
