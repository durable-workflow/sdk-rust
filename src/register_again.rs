//! A running worker registers again when the Server no longer knows it
//! (.github#954).
//!
//! That happens when the Server starts with an empty database, or deletes a
//! registration without heartbeats, for example of a computer that slept for a
//! day. No other process holds the worker ID then. Running activities go on.
//!
//! It also registers again when the Server gave its tasks to other workers,
//! because it heard nothing from it for too long. Then it finishes what it runs
//! first: a new registration puts its workflow tasks back in the queue at once,
//! and their local activities would run a second time.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use serde_json::Value;
use tokio::time::Instant;

use crate::{console, wait_for_worker_stop, Error, Outage, Result, Worker};

/// If the Server forgets the worker again within this time, the worker waits
/// before it registers once more.
const MEMORY: Duration = Duration::from_secs(180);
const LONGEST_WAIT: Duration = Duration::from_secs(60);

/// Whether the Server refused `error`'s request because it doesn't know the
/// worker. Other refusals of a registration keep their own handling, so that
/// two processes with one worker ID don't take turns.
pub(crate) fn unknown(error: &Error) -> bool {
    let Error::Http { body, .. } = error else {
        return false;
    };
    serde_json::from_str::<Value>(body).is_ok_and(|body| body["reason"] == "worker_not_registered")
}

/// Whether the Server refused a repeated poll: it had leased a task to it, the
/// answer got lost, and the task isn't this worker's any more. The next poll has
/// a new ID.
pub(crate) fn task_expired(error: &Error) -> bool {
    has_reason(error, "poll_cached_task_expired")
}

/// Whether the Server had given up on the registration of `error`'s request.
pub(crate) fn superseded(error: &Error) -> bool {
    has_reason(error, "worker_registration_superseded")
}

/// Whether another process has registered the worker's ID. This worker must not
/// register again, or the two take the ID from each other for good.
pub(crate) fn id_taken(error: &Error) -> bool {
    has_reason(error, "lease_credential_mismatch")
}

pub(crate) fn has_reason(error: &Error, reason: &str) -> bool {
    match error {
        Error::WorkerShutdown { primary, .. } => has_reason(primary, reason),
        Error::Http { body, .. } => {
            serde_json::from_str::<Value>(body).is_ok_and(|body| body["reason"] == reason)
        }
        _ => false,
    }
}

/// Whether the Server has no record of the activity whose outcome it got, as
/// after it lost its database.
pub(crate) fn activity_unknown(error: &Error) -> bool {
    matches!(error, Error::ActivityTaskRejected(rejection) if rejection.reason == "task_not_found")
}

/// A query poll can be answered like this at once. The other polls or a heartbeat find out what is
/// the case, so the worker only waits before its next query poll.
pub(crate) async fn wait_after_stale_query_poll(stop: Option<&AtomicBool>) {
    let pause = tokio::time::sleep(Duration::from_secs(1));
    match stop {
        Some(stop) => tokio::select! {
            () = wait_for_worker_stop(stop) => {}
            () = pause => {}
        },
        None => pause.await,
    }
}

fn wait_before(attempt: u32) -> Duration {
    match attempt {
        0 => Duration::ZERO,
        attempt => Duration::from_secs(1 << (attempt - 1).min(6)).min(LONGEST_WAIT),
    }
}

/// The registrations of one worker, shared by its poll lanes.
#[derive(Debug, Default)]
pub(crate) struct Registrations {
    count: AtomicU64,
    renewing: AtomicBool,
    refused: AtomicBool,
    taken: AtomicBool,
    superseded: AtomicBool,
    again: tokio::sync::Mutex<Again>,
}

#[derive(Debug, Default)]
struct Again {
    last: Option<Instant>,
    attempt: u32,
}

impl Again {
    fn next_wait(&mut self) -> Duration {
        self.attempt = match self.last {
            Some(last) if last.elapsed() < MEMORY => self.attempt.saturating_add(1),
            _ => 0,
        };
        wait_before(self.attempt)
    }
}

impl Registrations {
    /// Take this before a request, so that its late refusal doesn't count
    /// against a newer registration.
    pub(crate) fn current(&self) -> u64 {
        self.count.load(Ordering::SeqCst)
    }

    pub(crate) fn renewing(&self) -> bool {
        self.renewing.load(Ordering::SeqCst)
    }

    /// A new run of the worker finds out anew whether its ID is free.
    pub(crate) fn begin(&self) {
        self.taken.store(false, Ordering::SeqCst);
        self.superseded.store(false, Ordering::SeqCst);
    }

    /// The worker ends this registration because of `error`.
    pub(crate) fn ends_with(&self, error: &Error) {
        self.superseded
            .fetch_or(superseded(error), Ordering::SeqCst);
    }

    /// Whether the worker takes a new registration, because the Server had
    /// given up on this one. What was open then can fail in any way, so the
    /// error that the run ended with doesn't count (sdk-rust#743).
    pub(crate) fn superseded(&self) -> bool {
        self.superseded.load(Ordering::SeqCst) && !self.refused() && !self.id_taken()
    }

    /// Whether a refusal can be about the registration before this worker
    /// registered again, and not about another process.
    pub(crate) fn can_be_stale(&self, seen: u64) -> bool {
        self.renewing() || self.current() != seen
    }

    /// Like `can_be_stale`, after a registration on its way has ended.
    pub(crate) async fn is_stale(&self, seen: u64) -> bool {
        drop(self.again.lock().await);
        self.current() != seen
    }

    pub(crate) fn id_taken(&self) -> bool {
        self.taken.load(Ordering::SeqCst)
    }

    pub(crate) async fn until_id_taken(&self) {
        wait_for_worker_stop(&self.taken).await;
    }

    /// The Server refused to register the worker again.
    pub(crate) fn refused(&self) -> bool {
        self.refused.load(Ordering::SeqCst)
    }
}

impl Worker {
    /// Ends a worker whose ID another process has registered. The poll lanes and
    /// the heartbeat can all find out; the log says it once.
    pub(crate) fn id_taken_error(&self) -> Error {
        let message = format!(
            "another process has registered the worker ID {:?}, so this worker stops: give each \
             worker process a Worker::worker_id of its own, or set none",
            self.worker_id
        );
        if !self.registrations.taken.swap(true, Ordering::SeqCst) {
            tracing::error!(
                target: "durable_workflow::worker",
                worker_id = %self.worker_id,
                task_queue = %self.task_queue,
                "{message}"
            );
            console::without_subscriber(|| message.clone());
        }
        Error::WorkerLoop(message)
    }

    /// Waits before the next registration, longer each time.
    pub(crate) async fn wait_after_supersession(&self) {
        let mut again = self.registrations.again.lock().await;
        let delay = again.next_wait();
        again.last = Some(Instant::now() + delay);
        drop(again);
        tracing::warn!(
            target: "durable_workflow::worker",
            worker_id = %self.worker_id,
            task_queue = %self.task_queue,
            wait_seconds = delay.as_secs(),
            "the Server gave this worker's tasks to others, because it heard nothing from it for \
             too long; the worker registers again"
        );
        console::without_subscriber(|| {
            format!(
                "the Server gave the tasks of worker {} to others; it registers again",
                self.worker_id
            )
        });
        tokio::time::sleep(delay).await;
    }

    /// Registers this worker again after a request that the Server refused
    /// under registration `seen`. Returns `false` if the worker stops first,
    /// and an error if the Server refuses the registration for good.
    pub(crate) async fn register_again(&self, seen: u64, stop: &AtomicBool) -> Result<bool> {
        let mut again = self.registrations.again.lock().await;
        if self.registrations.current() != seen {
            return Ok(true);
        }
        if stop.load(Ordering::SeqCst) || self.registrations.refused() {
            return Ok(false);
        }
        let delay = again.next_wait();
        tracing::warn!(
            target: "durable_workflow::worker",
            worker_id = %self.worker_id,
            task_queue = %self.task_queue,
            wait_seconds = delay.as_secs(),
            "the Server no longer knows this worker; it registers again"
        );
        console::without_subscriber(|| {
            format!(
                "the Server no longer knows worker {}; it registers again",
                self.worker_id
            )
        });
        if !delay.is_zero() {
            tokio::select! {
                _ = tokio::time::sleep(delay) => {}
                _ = wait_for_worker_stop(stop) => return Ok(false),
            }
        }
        // The Server can have an empty database, and then none of the runs.
        self.client.clear_sticky_cache()?;
        self.registrations.renewing.store(true, Ordering::SeqCst);
        let mut outage = Outage::default();
        loop {
            // Boxed: a lane's future stays small.
            match Box::pin(self.register()).await {
                Ok(registration) if registration.registered => break,
                Ok(_) => {
                    self.registrations.refused.store(true, Ordering::SeqCst);
                    return Err(Error::WorkerLoop(format!(
                        "worker registration for {:?} was not accepted",
                        self.worker_id
                    )));
                }
                Err(error) if unknown(&error) || !self.outlives(&error) => {
                    self.registrations.refused.store(true, Ordering::SeqCst);
                    return Err(error);
                }
                Err(error) => {
                    if !self.wait_out(&error, &mut outage, stop).await {
                        return Ok(false);
                    }
                }
            }
        }
        self.log_server_back();
        if let Some(refused) = &self.client.refused_token {
            refused.accept_registration();
        }
        again.last = Some(Instant::now());
        self.registrations.count.fetch_add(1, Ordering::SeqCst);
        self.registrations.renewing.store(false, Ordering::SeqCst);
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_wait_is_longer_up_to_a_minute() {
        let waits: Vec<u64> = (0..10).map(|n| wait_before(n).as_secs()).collect();
        assert_eq!(waits, [0, 1, 2, 4, 8, 16, 32, 60, 60, 60]);
    }

    #[test]
    fn each_lost_registration_has_its_own_way_on() {
        for (reason, expected) in [
            ("worker_not_registered", [true, false, false]),
            ("worker_registration_superseded", [false, true, false]),
            ("lease_credential_mismatch", [false, false, true]),
            ("stale_worker_registration", [false, false, false]),
            ("unsupported_protocol_version", [false, false, false]),
        ] {
            let body = serde_json::json!({ "reason": reason }).to_string();
            let status = reqwest::StatusCode::CONFLICT;
            let error = Error::Http { status, body };
            let found = [unknown(&error), superseded(&error), id_taken(&error)];
            assert_eq!(found, expected, "{reason}");
            let ended = Error::WorkerShutdown {
                primary: Box::new(error),
                deregistration: Box::new(Error::Timeout),
            };
            let found = [superseded(&ended), id_taken(&ended)];
            assert_eq!(found, expected[1..], "{reason}");
        }
    }
}
