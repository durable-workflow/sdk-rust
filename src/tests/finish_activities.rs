//! sdk-rust#638: a worker that lost its registration, or whose build is
//! drained, lets its running activities report before it deregisters.

use super::*;

const POLL: &str = "/api/worker/activity-tasks/poll";
const COMPLETE: &str = "/api/worker/activity-tasks/long/complete";
const WORK: Duration = Duration::from_millis(600);

type Reply = Option<(&'static str, String)>;

fn refusal(status: &'static str, reason: &str) -> Reply {
    Some((status, json!({"reason":reason}).to_string()))
}

/// A heartbeat every second, one activity task, and an accepted report.
fn activity(path: &str, number: usize) -> Reply {
    let answer = match (path, number) {
        (POLL, 1) => json!({"task":{
            "task_id":"long","workflow_id":"w","run_id":"r","activity_execution_id":"e",
            "activity_attempt_id":"a","activity_type":"long","attempt_number":1,
            "lease_owner":"finishing-worker","task_queue":"finish","payload_codec":DEFAULT_CODEC,
            "arguments":encode_value_envelope(&json!([]), DEFAULT_CODEC).unwrap(),
        }}),
        ("/api/worker/register", _) => json!({
            "worker_id":"finishing-worker", "registered":true, "heartbeat_interval_seconds":1,
        }),
        (COMPLETE, _) => json!({"completed":true,"recorded":true}),
        _ => return None,
    };
    Some(("200 OK", answer.to_string()))
}

fn superseded(path: &str, _: &str, number: usize) -> Reply {
    match path {
        "/api/worker/heartbeat" if number == 2 => {
            refusal("409 Conflict", "worker_registration_superseded")
        }
        _ => activity(path, number),
    }
}

fn id_taken(path: &str, _: &str, number: usize) -> Reply {
    match path {
        POLL if number > 1 => refusal("409 Conflict", "lease_credential_mismatch"),
        _ => activity(path, number),
    }
}

/// The Server forgot the worker. The answer to a poll from before the worker
/// registered again names a token that no longer counts.
fn a_late_answer_to_an_old_poll(path: &str, _: &str, number: usize) -> Reply {
    match path {
        "/api/worker/heartbeat" if number == 1 => refusal("409 Conflict", "worker_not_registered"),
        POLL if number == 2 => {
            std::thread::sleep(Duration::from_millis(1_800));
            refusal("409 Conflict", "lease_credential_mismatch")
        }
        _ => activity(path, number),
    }
}

fn draining(path: &str, _: &str, number: usize) -> Reply {
    match path {
        POLL if number > 1 => Some((
            "409 Conflict",
            json!({"task":null,"poll_status":"draining","reason":"worker_draining"}).to_string(),
        )),
        _ => activity(path, number),
    }
}

/// The first report gets no usable answer after the worker lost its place.
fn superseded_with_a_lost_report(path: &str, body: &str, number: usize) -> Reply {
    match path {
        COMPLETE if number == 1 => refusal("503 Service Unavailable", "backend_unavailable"),
        _ => superseded(path, body, number),
    }
}

fn unauthorized(path: &str, _: &str, number: usize) -> Reply {
    match path {
        "/api/worker/heartbeat" if number > 1 => {
            refusal("401 Unauthorized", "authentication_failed")
        }
        _ => activity(path, number),
    }
}

struct Ended {
    result: Result<()>,
    server: MockWorkerServer,
}

impl Ended {
    fn requests(&self, path: &str) -> Vec<usize> {
        self.server
            .requests
            .lock()
            .unwrap()
            .iter()
            .enumerate()
            .filter(|(_, request)| request.path == path)
            .map(|(index, _)| index)
            .collect()
    }

    fn reported_before_deregistering(&self) {
        let deregistered = self.requests("/api/worker/registrations/finishing-worker/deregister");
        let deregistered = match deregistered.is_empty() {
            true => self.requests("/api/worker/registrations/finishing-worker"),
            false => deregistered,
        };
        let reported = self.requests(COMPLETE);
        assert!(!deregistered.is_empty());
        assert!(reported.last().expect("a report") < &deregistered[0]);
    }

    fn names_its_id(&self) {
        let error = self.result.as_ref().unwrap_err().to_string();
        assert!(
            error.contains(r#"registered the worker ID "finishing-worker""#),
            "{error}"
        );
        assert!(error.contains("of its own"), "{error}");
    }

    fn reason(&self) -> String {
        match &self.result {
            Err(Error::Http { body, .. }) => serde_json::from_str::<Value>(body).unwrap()["reason"]
                .as_str()
                .unwrap()
                .to_owned(),
            other => format!("{other:?}"),
        }
    }
}

async fn run(replies: RequestOverride, work: Duration, shutdown_after: Option<Duration>) -> Ended {
    run_with_drain(replies, work, shutdown_after, Duration::from_millis(300)).await
}

async fn run_with_drain(
    replies: RequestOverride,
    work: Duration,
    shutdown_after: Option<Duration>,
    drain: Duration,
) -> Ended {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(replies),
        concurrent_requests: true,
        ..MockWorkerBehavior::default()
    });
    let mut worker = Worker::new(Client::new(server.base_url()).unwrap(), "finish")
        .worker_id("finishing-worker")
        .refused_token_timeout(Duration::ZERO)
        .max_concurrent_activity_tasks(2);
    worker.register_activity("long", move |_, _| async move {
        tokio::time::sleep(work).await;
        Ok(json!("done"))
    });
    let shutdown = async {
        match shutdown_after {
            Some(delay) => tokio::time::sleep(delay).await,
            None => std::future::pending().await,
        }
    };
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        worker.run_until_with_drain(shutdown, drain, |_| {}),
    )
    .await
    .expect("the worker ends");
    Ended { result, server }
}

#[tokio::test]
async fn a_superseded_worker_reports_its_running_activity_and_registers_again() {
    let ended = run(superseded, 4 * WORK, Some(Duration::from_secs(4))).await;
    assert!(ended.result.is_ok(), "{}", ended.reason());
    assert_eq!(ended.requests(COMPLETE).len(), 1);
    ended.reported_before_deregistering();
    // Registering again hands out what the worker still runs.
    let registered = ended.requests("/api/worker/register");
    assert_eq!(registered.len(), 2);
    assert!(ended.requests(COMPLETE)[0] < registered[1]);
    assert!(*ended.requests(POLL).last().unwrap() > registered[1]);
}

#[tokio::test]
async fn a_shutdown_after_a_supersession_is_no_error() {
    let ended = run(superseded, Duration::from_secs(60), Some(4 * WORK)).await;
    assert!(ended.result.is_ok(), "{}", ended.reason());
    assert_eq!(ended.requests("/api/worker/register").len(), 1);
}

#[tokio::test]
async fn a_worker_whose_id_was_taken_reports_its_running_activity_first() {
    let ended = run(id_taken, SHORT, None).await;
    ended.names_its_id();
    assert_eq!(ended.requests(COMPLETE).len(), 1);
    // The registration belongs to the other process.
    assert_eq!(ended.requests("/api/worker/register").len(), 1);
    let paths = ended.server.captured_paths();
    assert!(!paths.iter().any(|path| path.contains("/registrations/")));
}

#[tokio::test]
async fn a_drained_worker_reports_its_running_activity_first() {
    let ended = run(draining, WORK, None).await;
    assert!(ended.result.is_ok(), "{}", ended.reason());
    ended.reported_before_deregistering();
}

#[tokio::test]
async fn an_unanswered_report_is_sent_again_before_the_worker_ends() {
    let stop = Some(Duration::from_secs(5));
    let ended = run(superseded_with_a_lost_report, 4 * WORK, stop).await;
    assert_eq!(ended.requests(COMPLETE).len(), 2);
    ended.reported_before_deregistering();
}

#[tokio::test]
async fn a_shutdown_still_ends_the_wait_for_a_running_activity() {
    let ended = run(id_taken, Duration::from_secs(60), Some(WORK)).await;
    ended.names_its_id();
    assert!(ended.requests(COMPLETE).is_empty());
}

#[tokio::test]
async fn a_worker_whose_id_was_taken_gives_its_activities_the_usual_time() {
    let ended = run(id_taken, Duration::from_secs(60), None).await;
    ended.names_its_id();
    assert!(ended.requests(COMPLETE).is_empty());
}

#[tokio::test]
async fn a_token_that_stays_refused_ends_the_worker_without_waiting_for_activities() {
    let ended = run(unauthorized, Duration::from_secs(60), None).await;
    assert!(
        matches!(&ended.result, Err(Error::WorkerTokenRefused { .. })),
        "{:?}",
        ended.result
    );
    assert!(ended.requests(COMPLETE).is_empty());
}

// durable-workflow/.github#933: SIGTERM while an activity runs, and the Server
// doesn't take its result at first.
const SHORT: Duration = Duration::from_millis(250);
const STOP: Option<Duration> = Some(Duration::from_millis(100));

fn storage_pressure_once(path: &str, _: &str, number: usize) -> Reply {
    match path {
        COMPLETE if number == 1 => Some((
            "503 Service Unavailable",
            json!({"reason":"storage_pressure","storage_state":"draining","retryable":true,
                "retry_after_seconds":1,"request_admitted":false})
            .to_string(),
        )),
        _ => activity(path, number),
    }
}

fn unavailable_after_the_shutdown_time(path: &str, _: &str, number: usize) -> Reply {
    match path {
        COMPLETE if number <= 2 => refusal("503 Service Unavailable", "backend_unavailable"),
        _ => activity(path, number),
    }
}

fn never_takes_a_report(path: &str, _: &str, number: usize) -> Reply {
    match path {
        COMPLETE => refusal("503 Service Unavailable", "backend_unavailable"),
        _ => activity(path, number),
    }
}

fn never_answers_a_report(path: &str, _: &str, number: usize) -> Reply {
    if path == COMPLETE {
        std::thread::sleep(Duration::from_secs(8));
    }
    activity(path, number)
}

fn attempt_closed(path: &str, _: &str, number: usize) -> Reply {
    match path {
        COMPLETE => Some((
            "409 Conflict",
            json!({"reason":"attempt_closed","recorded":false,"task_id":"long",
                "activity_attempt_id":"a"})
            .to_string(),
        )),
        _ => activity(path, number),
    }
}

// The Server gives the tasks of a worker that it doesn't hear from to another one.
#[tokio::test]
async fn a_stopping_worker_sends_heartbeats_until_its_last_task_has_ended() {
    fn replies(path: &str, _: &str, number: usize) -> Reply {
        activity(path, number)
    }
    let (work, drain) = (Duration::from_millis(3_500), Duration::from_secs(8));
    let ended = run_with_drain(replies, work, Some(Duration::from_millis(1_500)), drain).await;
    assert!(ended.result.is_ok(), "{:?}", ended.result);
    let heartbeats = ended.requests("/api/worker/heartbeat");
    let reported = ended.requests(COMPLETE);
    assert!(heartbeats.len() >= 4, "{heartbeats:?}");
    assert!(heartbeats[3] < reported[0], "{heartbeats:?} {reported:?}");
    ended.reported_before_deregistering();
    let requests = ended.server.requests.lock().unwrap();
    let slots: Vec<Value> = heartbeats
        .iter()
        .map(|index| {
            serde_json::from_str::<Value>(&requests[*index].body).unwrap()["task_slots"].take()
        })
        .collect();
    assert_ne!(slots[0]["activity_available"], 0);
    let none = json!({"workflow_available":0,"activity_available":0,"session_available":0});
    assert!(slots[2..].iter().all(|free| *free == none), "{slots:?}");
}

#[tokio::test]
async fn a_stopping_worker_repeats_its_report_until_the_server_takes_it() {
    for replies in [
        storage_pressure_once as RequestOverride,
        unavailable_after_the_shutdown_time,
    ] {
        let ended = run(replies, SHORT, STOP).await;
        assert!(ended.result.is_ok(), "{:?}", ended.result);
        assert!(ended.requests(COMPLETE).len() > 1);
        ended.reported_before_deregistering();
    }
}

#[tokio::test]
async fn a_stopping_worker_names_the_activity_it_could_not_report() {
    for (replies, failure) in [
        (
            never_takes_a_report as RequestOverride,
            "backend_unavailable",
        ),
        (never_answers_a_report, "the Server did not answer"),
    ] {
        let ended = run(replies, SHORT, STOP).await;
        let Err(Error::WorkerLoop(message)) = &ended.result else {
            panic!("a lost outcome must end in an error: {:?}", ended.result);
        };
        for part in [
            "outcome of activity long (workflow w, attempt 1, task long)",
            failure,
            "it runs again if its retry policy allows it",
        ] {
            assert!(message.contains(part), "{message}");
        }
        ended.reported_before_deregistering();
    }
}

#[tokio::test]
async fn a_closed_attempt_and_an_unfinished_activity_are_no_error_of_a_stopping_worker() {
    let ended = run(attempt_closed, SHORT, STOP).await;
    assert!(ended.result.is_ok(), "{:?}", ended.result);
    let ended = run(
        |path, _, number| activity(path, number),
        Duration::from_secs(60),
        STOP,
    )
    .await;
    assert!(ended.result.is_ok(), "{:?}", ended.result);
    assert!(ended.requests(COMPLETE).is_empty());
}

#[tokio::test]
async fn a_late_answer_to_an_old_poll_does_not_end_a_worker_that_registered_again() {
    let stop = Some(Duration::from_millis(3_500));
    let ended = run(a_late_answer_to_an_old_poll, SHORT, stop).await;
    assert!(ended.result.is_ok(), "{}", ended.reason());
    assert_eq!(ended.requests("/api/worker/register").len(), 2);
}
