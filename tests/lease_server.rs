//! What a worker holds: the lease of a task while the Server is away, and its
//! worker sessions. Each step runs once.
//!
//! These tests need an empty Server of their own:
//! `DURABLE_WORKFLOW_SERVER_URL` and `DURABLE_WORKFLOW_AUTH_TOKEN` name it.

use durable_workflow::{
    json, ActivityError, ActivityOptions, ActivityRetryPolicy, CancelOptions, CancellationPolicy,
    Client, Error, LocalActivityOptions, ParallelOperation, Worker, WorkerSessionOptions,
    WorkflowHandle, WorkflowHistoryOptions, WorkflowResultOptions,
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
    /// It answers each request for a workflow task with 503, and each
    /// confirmation that a cancelled activity has stopped.
    Unavailable,
    /// Nobody listens on its port.
    Refuses,
    /// It takes the connection and doesn't answer.
    Silent,
    /// It does what is asked, and the answer gets lost.
    LosesAnswers,
    /// It gets each renewal of a workflow task's lease late, and each question
    /// about what it supports.
    SlowRequests,
    /// It answers each of them late.
    SlowAnswers,
}

/// Stands before the Server.
struct Relay {
    url: String,
    until: Arc<Mutex<Option<Instant>>>,
    refused: Arc<AtomicUsize>,
    /// When the worker completed workflow tasks.
    completed: Arc<Mutex<Vec<Instant>>>,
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
            completed: Arc::default(),
        };
        let (until, refused) = (relay.until.clone(), relay.refused.clone());
        let completed = relay.completed.clone();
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
                let (waits, away, completed) = (waits.clone(), away.clone(), completed.clone());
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
                    let asks = path.contains("/worker/workflow-tasks/")
                        || path.ends_with("/acknowledge-cancellation");
                    if away() && form == Away::Unavailable && asks {
                        refused.fetch_add(1, Ordering::SeqCst);
                        let body = r#"{"reason":"away_for_a_test"}"#;
                        let head = "HTTP/1.1 503 Service Unavailable\r\nconnection: close";
                        let answer =
                            format!("{head}\r\ncontent-length: {}\r\n\r\n{body}", body.len());
                        let _ = incoming.write_all(answer.as_bytes());
                        return;
                    }
                    let lost = away() && form == Away::LosesAnswers;
                    let workflow = path.contains("/worker/workflow-tasks/");
                    if workflow && path.ends_with("/complete") {
                        completed.lock().unwrap().push(Instant::now());
                    }
                    let late = |slow| {
                        let renewal = workflow && path.ends_with("/heartbeat");
                        if (renewal || path.ends_with("/cluster/info")) && form == slow {
                            std::thread::sleep(Duration::from_millis(1500));
                        }
                    };
                    late(Away::SlowRequests);
                    let mut outgoing = TcpStream::connect(&target).unwrap();
                    outgoing.write_all(&request).unwrap();
                    late(Away::SlowAnswers);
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

/// A local activity of `takes` milliseconds with a limit of `limit` seconds.
#[derive(Clone, Copy, Debug)]
struct Limited {
    slow: Away,
    takes: u64,
    limit: u64,
    /// It holds its thread all the time.
    blocks: bool,
}

/// Tells when it began and ended.
struct Lived(Instant, Life);

type Life = Arc<Mutex<Option<(Instant, Instant)>>>;

impl Drop for Lived {
    fn drop(&mut self) {
        *self.1.lock().unwrap() = Some((self.0, Instant::now()));
    }
}

/// What a function should not do, and some do: the executor can't go on with
/// anything else on this thread.
fn hold_the_thread(time: Duration) {
    std::thread::sleep(time);
}

async fn limited(activity: Limited) -> Result<(), String> {
    let queue = unique("limited");
    let relay = Relay::start("", Duration::ZERO, activity.slow);
    let mut worker =
        Worker::new(client(&relay.url), &queue).poll_timeout(Duration::from_millis(500));
    let (runs, lived) = (Arc::new(AtomicUsize::new(0)), Life::default());
    let (count, lives) = (runs.clone(), lived.clone());
    worker.register_activity("step", move |_, _| {
        count.fetch_add(1, Ordering::SeqCst);
        let lives = Lived(Instant::now(), lives.clone());
        async move {
            let _lives = lives;
            let takes = Duration::from_millis(activity.takes);
            if activity.blocks {
                hold_the_thread(takes);
            } else {
                sleep(takes).await;
            }
            Ok(json!("done"))
        }
    });
    worker.register_workflow("limited", move |ctx, _| async move {
        let options = LocalActivityOptions::new()
            .start_to_close_timeout(Duration::from_secs(activity.limit))
            .retry_policy(ActivityRetryPolicy::new(1));
        let step = ctx.local_activity_with_options("step", options, json!([]));
        match step.await {
            Ok(done) => Ok(done),
            Err(Error::ActivityFailed(failure)) => Ok(json!(format!("{:?}", failure.kind))),
            Err(error) => Err(error),
        }
    });
    let run = client(&server())
        .start_workflow("limited", &queue, &queue, json!([]))
        .await
        .unwrap();
    let mut result = None;
    worker
        .run_until(async {
            let options = WorkflowResultOptions::default().timeout(Duration::from_secs(60));
            result = Some(run.result(options).await);
        })
        .await
        .unwrap();
    let (began, ended) = lived.lock().unwrap().unwrap();
    let (lived, completed) = (ended - began, relay.completed.lock().unwrap());
    let reported = completed.iter().find(|at| **at >= ended).unwrap();
    let reported = *reported - ended;
    let in_time = activity.takes < activity.limit * 1000;
    let expected = if in_time {
        json!("done")
    } else {
        json!("TimedOut")
    };
    // It is dropped at its limit, unless it holds its thread.
    let most = if in_time || activity.blocks {
        Duration::from_millis(activity.takes)
    } else {
        Duration::from_secs(activity.limit)
    };
    let runs = runs.load(Ordering::SeqCst);
    let result = result.unwrap();
    let what = format!(
        "{activity:?}: {result:?}, {runs} runs, it lived {lived:?} and was reported after {reported:?}"
    );
    println!("{what}");
    let soon = Duration::from_millis(400);
    let right = result.is_ok_and(|result| result == expected);
    if right && runs == 1 && lived < most + soon && reported < soon {
        Ok(())
    } else {
        Err(what)
    }
}

/// The time at which a local activity ends decides, and not when the Server
/// answers. It's reported at once.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn slow_renewals_decide_nothing_about_a_local_activity() {
    let mut wrong = Vec::new();
    // What holds its thread comes last. It could hold up the others.
    for (takes, limit, blocks) in [(2400, 3, false), (6000, 2, false), (3000, 2, true)] {
        let run = |slow| {
            tokio::spawn(limited(Limited {
                slow,
                takes,
                limit,
                blocks,
            }))
        };
        for ended in [run(Away::SlowRequests), run(Away::SlowAnswers)] {
            wrong.extend(ended.await.unwrap().err());
        }
    }
    assert_eq!(wrong, Vec::<String>::new());
}

/// The run is cancelled just before its local activity ends, too late for the
/// worker to hear of it. The Server refuses the group that the workflow starts
/// next, but the local activity counts and doesn't run again.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_local_activity_counts_if_the_run_is_cancelled_just_before_its_end() {
    for fails in [false, true] {
        let queue = unique("last");
        let client = client(&server());
        let mut worker =
            Worker::new(client.clone(), &queue).poll_timeout(Duration::from_millis(500));
        let runs = Arc::new(AtomicUsize::new(0));
        let (count, canceller, id) = (runs.clone(), client.clone(), queue.clone());
        worker.register_activity("step", move |_, _| {
            count.fetch_add(1, Ordering::SeqCst);
            let (client, id) = (canceller.clone(), id.clone());
            async move {
                // The worker renews after each second.
                sleep(Duration::from_millis(2200)).await;
                let run = client.workflow_handle(id, None);
                run.cancel(CancelOptions::new()).await?;
                sleep(Duration::from_millis(200)).await;
                if fails {
                    return Err(ActivityError::new("Declined", "declined").into());
                }
                Ok(json!("done"))
            }
        });
        worker.register_workflow("last", |ctx, _| async move {
            let _ = ctx.local_activity("step", json!([])).await;
            let nap = || ParallelOperation::timer(Duration::from_secs(60));
            ctx.parallel(vec![nap(), nap()]).await?;
            Ok(json!("over"))
        });
        let run = client
            .start_workflow("last", &queue, &queue, json!([]))
            .await
            .unwrap();
        let mut result = None;
        worker
            .run_until(async {
                let options = WorkflowResultOptions::default().timeout(Duration::from_secs(50));
                result = Some(run.result(options).await);
            })
            .await
            .unwrap();
        let history = client
            .get_workflow_history(
                &run.workflow_id,
                run.run_id.as_deref().unwrap(),
                WorkflowHistoryOptions::new().page_size(1000),
            )
            .await
            .unwrap();
        let kinds: Vec<_> = history
            .events
            .iter()
            .map(|event| event.event_type.as_str())
            .collect();
        let end = if fails {
            "ActivityFailed"
        } else {
            "ActivityCompleted"
        };
        let ends = kinds.iter().filter(|kind| **kind == end).count();
        let result = result.unwrap();
        let what = format!(
            "{result:?}, {} runs: {kinds:?}",
            runs.load(Ordering::SeqCst)
        );
        println!("{what}");
        assert!(matches!(result, Err(Error::WorkflowCancelled(_))), "{what}");
        assert_eq!((runs.load(Ordering::SeqCst), ends), (1, 1), "{what}");
    }
}

/// The Server is away when the cleanup's local activity has ended. Its result
/// arrives afterwards, whatever this machine's clock says.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn the_cleanup_of_a_cancelled_run_outlasts_an_outage() {
    let queue = unique("cleanup");
    let relay = Arc::new(Relay::start("", Duration::ZERO, Away::Unavailable));
    let mut worker =
        Worker::new(client(&relay.url), &queue).poll_timeout(Duration::from_millis(500));
    let runs = Arc::new(AtomicUsize::new(0));
    let (count, away) = (runs.clone(), relay.clone());
    worker.register_activity("clean", move |_, _| {
        count.fetch_add(1, Ordering::SeqCst);
        let away = away.clone();
        async move {
            sleep(Duration::from_secs(1)).await;
            away.go_away(Duration::from_secs(3));
            Ok(json!(null))
        }
    });
    worker.register_workflow("cleanup", |ctx, _| async move {
        let _ = ctx.sleep(Duration::from_secs(3600)).await;
        ctx.local_activity("clean", json!([])).await
    });
    let run = client(&server())
        .start_workflow("cleanup", &queue, &queue, json!([]))
        .await
        .unwrap();
    let mut result = None;
    worker
        .run_until(async {
            sleep(Duration::from_secs(2)).await;
            let options = CancelOptions::new().cleanup_timeout(Duration::from_secs(60));
            run.cancel(options).await.unwrap();
            let options = WorkflowResultOptions::default().timeout(Duration::from_secs(90));
            result = Some(run.result(options).await);
        })
        .await
        .unwrap();
    let history = client(&server())
        .get_workflow_history(
            &run.workflow_id,
            run.run_id.as_deref().unwrap(),
            WorkflowHistoryOptions::new().page_size(1000),
        )
        .await
        .unwrap();
    let kinds: Vec<_> = history
        .events
        .iter()
        .map(|event| event.event_type.as_str())
        .collect();
    let (runs, refused) = (
        runs.load(Ordering::SeqCst),
        relay.refused.load(Ordering::SeqCst),
    );
    let what = format!("{result:?}, {runs} runs, {refused} refused: {kinds:?}");
    println!("{what}");
    assert!(refused > 0 && runs == 1, "{what}");
    assert!(kinds.contains(&"ActivityCompleted"), "{what}");
}

/// The run waits until a cancelled activity has stopped. The Server is away when
/// the worker confirms that, so the worker confirms it again. Without that, the
/// run would wait for a third of its cleanup time, 20 seconds.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn the_confirmation_of_a_stop_outlasts_an_outage() {
    let queue = unique("stop");
    let away = Duration::from_secs(6);
    let relay = Relay::start("/acknowledge-cancellation", away, Away::Unavailable);
    let mut worker =
        Worker::new(client(&relay.url), &queue).poll_timeout(Duration::from_millis(500));
    worker.register_activity("work", |ctx, _| async move {
        loop {
            sleep(Duration::from_millis(500)).await;
            ctx.heartbeat(json!(null)).await?;
        }
    });
    let cleanups = Arc::new(AtomicUsize::new(0));
    let count = cleanups.clone();
    worker.register_activity("clean", move |_, _| {
        count.fetch_add(1, Ordering::SeqCst);
        async { Ok(json!(null)) }
    });
    worker.register_workflow("stop", |ctx, _| async move {
        let options = ActivityOptions::new()
            .cancellation_policy(CancellationPolicy::WaitCancellationCompleted);
        let _ = ctx.activity_with_options("work", options, json!([])).await;
        ctx.activity("clean", json!([])).await
    });
    let run = client(&server())
        .start_workflow("stop", &queue, &queue, json!([]))
        .await
        .unwrap();
    let mut outcome = None;
    worker
        .run_until(async {
            sleep(Duration::from_secs(2)).await;
            let asked = Instant::now();
            let options = CancelOptions::new().cleanup_timeout(Duration::from_secs(60));
            run.cancel(options).await.unwrap();
            let options = WorkflowResultOptions::default().timeout(Duration::from_secs(90));
            outcome = Some((run.result(options).await, asked.elapsed()));
        })
        .await
        .unwrap();
    let refused = relay.refused.load(Ordering::SeqCst);
    let cleanups = cleanups.load(Ordering::SeqCst);
    let (result, took) = outcome.unwrap();
    let what = format!("{result:?} after {took:?}, {cleanups} cleanups, {refused} refused");
    println!("{what}");
    assert!(refused > 0 && cleanups == 1, "{what}");
    assert!(took < Duration::from_secs(18), "{what}");
}
