//! What a worker holds: the lease of a task while the Server is away, and its
//! worker sessions. Each step runs once.
//!
//! These tests need an empty Server of their own:
//! `DURABLE_WORKFLOW_SERVER_URL` and `DURABLE_WORKFLOW_AUTH_TOKEN` name it.

use durable_workflow::{
    json, ActivityOptions, ActivityRetryPolicy, Client, LocalActivityOptions, Worker,
    WorkerSessionOptions, WorkflowHandle, WorkflowResultOptions,
};
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::time::sleep;

fn client(url: &str) -> Client {
    Client::builder(url)
        .token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()))
        .build()
        .unwrap()
}

fn server() -> String {
    std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap()
}

fn unique(name: &str) -> String {
    format!("{name}-{}", durable_workflow::Uuid::new_v4())
}

/// How the Server is away.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Away {
    /// It answers each request for a workflow task with 503.
    Unavailable,
    /// Nobody listens on its port.
    Refuses,
    /// It takes the connection and doesn't answer.
    Silent,
    /// It does what is asked, and the answer gets lost.
    LosesAnswers,
}

/// Stands before the Server.
struct Relay {
    url: String,
    until: Arc<Mutex<Option<Instant>>>,
    refused: Arc<AtomicUsize>,
}

impl Relay {
    /// An outage of `lasts` begins with the first request that ends in `at`.
    fn start(at: &'static str, lasts: Duration, form: Away) -> Self {
        let target = server().replace("http://", "");
        let target = target.trim_end_matches('/').to_owned();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let relay = Self {
            url: format!("http://{}", listener.local_addr().unwrap()),
            until: Arc::default(),
            refused: Arc::default(),
        };
        let (until, refused) = (relay.until.clone(), relay.refused.clone());
        let waits = Arc::new(AtomicBool::new(!at.is_empty()));
        let address = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        std::thread::spawn(move || {
            let away = {
                let until = until.clone();
                move || {
                    let until = *until.lock().unwrap();
                    until.is_some_and(|end| Instant::now() < end)
                }
            };
            let mut listener = Some(listener);
            loop {
                if form == Away::Refuses && away() {
                    listener = None;
                    sleep_briefly();
                    continue;
                }
                let listening = listener.get_or_insert_with(|| TcpListener::bind(address).unwrap());
                listening.set_nonblocking(true).unwrap();
                let Ok((mut incoming, _)) = listening.accept() else {
                    sleep_briefly();
                    continue;
                };
                let (target, until, refused) = (target.clone(), until.clone(), refused.clone());
                let (waits, away) = (waits.clone(), away.clone());
                std::thread::spawn(move || {
                    incoming.set_nonblocking(false).unwrap();
                    let Some((path, request)) = read_request(&mut incoming) else {
                        return;
                    };
                    if path.ends_with(at) && waits.swap(false, Ordering::SeqCst) {
                        *until.lock().unwrap() = Some(Instant::now() + lasts);
                    }
                    if away() && form == Away::Silent {
                        while away() {
                            sleep_briefly();
                        }
                        return;
                    }
                    if away()
                        && form == Away::Unavailable
                        && path.contains("/worker/workflow-tasks/")
                    {
                        refused.fetch_add(1, Ordering::SeqCst);
                        let body = r#"{"reason":"away_for_a_test"}"#;
                        let head = "HTTP/1.1 503 Service Unavailable\r\nconnection: close";
                        let answer =
                            format!("{head}\r\ncontent-length: {}\r\n\r\n{body}", body.len());
                        let _ = incoming.write_all(answer.as_bytes());
                        return;
                    }
                    let lost = away() && form == Away::LosesAnswers;
                    let mut outgoing = TcpStream::connect(&target).unwrap();
                    outgoing.write_all(&request).unwrap();
                    if lost {
                        let _ = std::io::copy(&mut outgoing, &mut std::io::sink());
                    } else {
                        let _ = std::io::copy(&mut outgoing, &mut incoming);
                    }
                    let _ = incoming.shutdown(Shutdown::Both);
                });
            }
        });
        relay
    }

    fn go_away(&self, lasts: Duration) {
        *self.until.lock().unwrap() = Some(Instant::now() + lasts);
    }
}

fn sleep_briefly() {
    std::thread::sleep(Duration::from_millis(5));
}

/// The path of a request, and its bytes for a connection of their own.
fn read_request(incoming: &mut TcpStream) -> Option<(String, Vec<u8>)> {
    let mut bytes = Vec::new();
    let mut buffer = [0; 8192];
    loop {
        let read = incoming.read(&mut buffer).ok().filter(|read| *read > 0)?;
        bytes.extend_from_slice(&buffer[..read]);
        let Some(end) = bytes.windows(4).position(|part| part == b"\r\n\r\n") else {
            continue;
        };
        let head = String::from_utf8_lossy(&bytes[..end]).into_owned();
        let named = |line: &str, name: &str| line.to_ascii_lowercase().starts_with(name);
        let length = head
            .lines()
            .find(|line| named(line, "content-length:"))
            .map_or(0, |line| line[15..].trim().parse::<usize>().unwrap());
        if bytes.len() < end + 4 + length {
            continue;
        }
        let path = head.split_whitespace().nth(1)?.to_owned();
        let kept: Vec<_> = head
            .lines()
            .filter(|line| !named(line, "connection:"))
            .collect();
        let mut request =
            format!("{}\r\nconnection: close\r\n\r\n", kept.join("\r\n")).into_bytes();
        request.extend_from_slice(&bytes[end + 4..]);
        return Some((path, request));
    }
}

struct Outage {
    name: &'static str,
    /// How long the local activity runs.
    activity: u64,
    /// When the outage begins, counted from the start of the activity.
    from: Option<u64>,
    /// Or the request with which it begins.
    at: &'static str,
    lasts: u64,
}

async fn local_activity_through(outage: Outage) -> Result<(), String> {
    let name = outage.name;
    let queue = unique("outage");
    let relay = Arc::new(Relay::start(
        outage.at,
        Duration::from_secs(outage.lasts),
        Away::Unavailable,
    ));
    let mut worker =
        Worker::new(client(&relay.url), &queue).poll_timeout(Duration::from_millis(500));
    let runs = Arc::new(AtomicUsize::new(0));
    let (count, away) = (runs.clone(), relay.clone());
    worker.register_activity("local", move |_, _| {
        count.fetch_add(1, Ordering::SeqCst);
        let away = away.clone();
        async move {
            let before = outage.from.unwrap_or(outage.activity);
            sleep(Duration::from_secs(before)).await;
            if outage.from.is_some() {
                away.go_away(Duration::from_secs(outage.lasts));
            }
            sleep(Duration::from_secs(outage.activity - before)).await;
            Ok(json!("done"))
        }
    });
    worker.register_workflow("outage", |ctx, _| async move {
        let done = ctx.local_activity("local", json!([])).await?;
        let scope = ctx.cancellation_scope(false, kept).await?;
        scope.context().sleep(Duration::from_secs(1)).await?;
        Ok(done)
    });
    let handle = client(&server())
        .start_workflow(
            "outage",
            &queue,
            &unique(&name.replace(" ", "-")),
            json!([]),
        )
        .await
        .unwrap();
    let ended = async {
        let options = WorkflowResultOptions::default().timeout(Duration::from_secs(170));
        handle.result(options).await
    };
    let (send, result) = tokio::sync::oneshot::channel();
    worker
        .run_until(async {
            let _ = send.send(ended.await);
        })
        .await
        .unwrap();
    let result = result.await.unwrap();
    let (runs, refused) = (
        runs.load(Ordering::SeqCst),
        relay.refused.load(Ordering::SeqCst),
    );
    println!("{name}: {result:?}, {runs} runs, {refused} requests refused");
    match (result, runs, refused) {
        (Ok(done), 1, 1..) if done == json!("done") => Ok(()),
        (result, ..) => Err(format!(
            "{name}: {result:?}, {runs} runs, {refused} refused"
        )),
    }
}

/// The lease of a workflow task lasts for 60 seconds from its last renewal.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_local_activity_runs_once_while_the_server_is_away() {
    let outage = |name, activity, from, at, lasts| {
        tokio::spawn(local_activity_through(Outage {
            name,
            activity,
            from,
            at,
            lasts,
        }))
    };
    let mut wrong = Vec::new();
    for ended in [
        outage("during the activity", 20, Some(5), "", 10),
        outage("when it ends", 5, Some(5), "", 10),
        outage("when a long one ends", 50, Some(50), "", 25),
        outage("before the scope is recorded", 1, None, "/checkpoint", 10),
        outage("when the scope opens", 1, None, "/open", 10),
        outage("at the end of the task", 1, None, "/complete", 10),
    ] {
        wrong.extend(ended.await.unwrap().err());
    }
    assert_eq!(wrong, Vec::<String>::new());
}

/// The Server is away for `lasts` seconds from the `from`th of the only attempt, which ends
/// after `ends` seconds.
#[derive(Clone, Copy, Debug)]
struct Attempt {
    kind: &'static str,
    away: Away,
    from: f64,
    lasts: f64,
    ends: f64,
    /// It sends a heartbeat this often, if at all, and has this long for each.
    beats: Option<(f64, u64)>,
}

async fn attempt_through(attempt: Attempt) -> Result<(), String> {
    let seconds = Duration::from_secs_f64;
    let queue = unique("through");
    let relay = Arc::new(Relay::start("", seconds(attempt.lasts), attempt.away));
    let mut worker =
        Worker::new(client(&relay.url), &queue).poll_timeout(Duration::from_millis(500));
    let runs = Arc::new(AtomicUsize::new(0));
    let (count, away) = (runs.clone(), relay.clone());
    worker.register_activity("step", move |ctx, _| {
        count.fetch_add(1, Ordering::SeqCst);
        let away = away.clone();
        async move {
            tokio::spawn(async move {
                sleep(seconds(attempt.from)).await;
                away.go_away(seconds(attempt.lasts));
            });
            let Some((every, _)) = attempt.beats else {
                sleep(seconds(attempt.ends)).await;
                return Ok(json!("done"));
            };
            let began = Instant::now();
            while began.elapsed() < seconds(attempt.ends) {
                ctx.heartbeat(json!({})).await?;
                sleep(seconds(every)).await;
            }
            Ok(json!("done"))
        }
    });
    worker.register_workflow("through", move |ctx, _| async move {
        let once = ActivityRetryPolicy::new(1);
        let mut local = LocalActivityOptions::new().retry_policy(once.clone());
        let mut options = ActivityOptions::new().retry_policy(once);
        if let Some((_, limit)) = attempt.beats {
            local = local.heartbeat_timeout(Duration::from_secs(limit));
            options = options.heartbeat_timeout(Duration::from_secs(limit));
        }
        match attempt.kind {
            "activity" => ctx.activity_with_options("step", options, json!([])).await,
            "local" => {
                ctx.local_activity_with_options("step", local, json!([]))
                    .await
            }
            _ => {
                let (timer, done) = tokio::join!(
                    ctx.sleep(Duration::from_secs(1)),
                    ctx.local_activity_with_options("step", local, json!([])),
                );
                timer?;
                done
            }
        }
    });
    let handle = client(&server())
        .start_workflow("through", &queue, &unique("through"), json!([]))
        .await
        .unwrap();
    let options = WorkflowResultOptions::default().timeout(Duration::from_secs(90));
    let result = Mutex::new(None);
    let ended = async { *result.lock().unwrap() = Some(handle.result(options).await) };
    worker.run_until(ended).await.unwrap();
    match (
        result.into_inner().unwrap().unwrap(),
        runs.load(Ordering::SeqCst),
    ) {
        (Ok(done), 1) if done == json!("done") => Ok(()),
        (result, runs) => Err(format!("{attempt:?}: {result:?}, {runs} runs")),
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn the_only_attempt_of_an_activity_outlasts_an_outage() {
    let mut attempts = Vec::new();
    for kind in ["activity", "local", "local beside a timer"] {
        for away in [Away::Refuses, Away::Silent, Away::LosesAnswers] {
            // The outage passes while it runs, or holds its result up.
            let goes_on = Attempt {
                kind,
                away,
                from: 1.0,
                lasts: 3.0,
                ends: 6.0,
                beats: Some((0.5, 5)),
            };
            attempts.push(goes_on);
            attempts.push(Attempt {
                ends: 2.5,
                beats: None,
                ..goes_on
            });
            // One of few heartbeats falls into the outage. Nobody else sends it again.
            attempts.push(Attempt {
                from: 5.5,
                lasts: 3.0,
                ends: 12.0,
                beats: Some((6.0, 10)),
                ..goes_on
            });
        }
    }
    let ended: Vec<_> = attempts
        .into_iter()
        .map(|one| tokio::spawn(attempt_through(one)))
        .collect();
    let mut wrong = Vec::new();
    for ended in ended {
        wrong.extend(ended.await.unwrap().err());
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Each step runs in one session. `close` closes it from the first step.
fn session_worker(url: &str, queue: &str, close: bool, steps: &Arc<AtomicUsize>) -> Worker {
    let mut worker = Worker::new(client(url), queue).poll_timeout(Duration::from_millis(500));
    let session = WorkerSessionOptions::new(format!("{queue}-session")).queue(queue);
    worker.register_workflow("steps", move |ctx, _| {
        let session = session.clone();
        async move {
            let first = ctx.activity_with_options("step", ActivityOptions::new(), json!([close]));
            first.in_worker_session(session.clone()).await?;
            if close {
                return ctx.activity("step", json!([false])).await;
            }
            ctx.sleep(Duration::from_secs(5)).await?;
            let last = ctx.activity_with_options("step", ActivityOptions::new(), json!([false]));
            last.in_worker_session(session).await
        }
    });
    let count = steps.clone();
    worker.register_activity("step", move |ctx, input| {
        let step = count.fetch_add(1, Ordering::SeqCst) + 1;
        async move {
            if input[0] == true {
                let session = ctx.worker_session().unwrap();
                session.close("done").await?;
                assert!(!ctx.heartbeat(json!("still here")).await?.should_stop());
                sleep(Duration::from_secs(2)).await;
            }
            Ok(json!(step))
        }
    });
    worker
}

async fn started(queue: &str) -> WorkflowHandle {
    client(&server())
        .start_workflow("steps", queue, &unique("steps"), json!([]))
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn an_activity_can_close_its_own_session() {
    let (queue, steps) = (unique("closes"), Arc::new(AtomicUsize::new(0)));
    let worker = session_worker(&server(), &queue, true, &steps);
    let handle = started(&queue).await;
    let options = WorkflowResultOptions::default().timeout(Duration::from_secs(40));
    let result = Mutex::new(None);
    let ended = async { *result.lock().unwrap() = Some(handle.result(options).await) };
    worker.run_until(ended).await.unwrap();
    assert_eq!(result.into_inner().unwrap().unwrap().unwrap(), json!(2));
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_worker_with_a_session_stops_without_an_error_and_the_next_one_goes_on() {
    let (queue, steps) = (unique("stops"), Arc::new(AtomicUsize::new(0)));
    let handle = started(&queue).await;
    let first_step = async {
        while steps.load(Ordering::SeqCst) == 0 {
            sleep(Duration::from_millis(50)).await;
        }
        sleep(Duration::from_secs(1)).await;
    };
    let first = session_worker(&server(), &queue, false, &steps);
    first.run_until(first_step).await.unwrap();
    let next = session_worker(&server(), &queue, false, &steps);
    let options = WorkflowResultOptions::default().timeout(Duration::from_secs(40));
    let result = Mutex::new(None);
    let ended = async { *result.lock().unwrap() = Some(handle.result(options).await) };
    next.run_until(ended).await.unwrap();
    assert_eq!(result.into_inner().unwrap().unwrap().unwrap(), json!(2));
}

/// Opens a scope and keeps its handle for later code.
async fn kept(
    ctx: durable_workflow::WorkflowContext,
) -> durable_workflow::Result<durable_workflow::CancellationScope> {
    Ok(ctx.current_cancellation_scope().unwrap())
}
