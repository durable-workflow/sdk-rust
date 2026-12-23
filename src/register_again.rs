//! A running worker registers again when the Server no longer knows it
//! (.github#954).
//!
//! That happens when the Server starts with an empty database, or deletes a
//! registration without heartbeats, for example of a computer that slept for a
//! day. No other process holds the worker ID then. Running activities go on.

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

/// Whether the Server has no record of the activity whose outcome it got, as
/// after it lost its database.
pub(crate) fn activity_unknown(error: &Error) -> bool {
    matches!(error, Error::ActivityTaskRejected(rejection) if rejection.reason == "task_not_found")
}

/// Servers before 3.76.0 answer a query poll like this at once, and also if
/// they don't know the worker. The other polls or a heartbeat find out what is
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
    again: tokio::sync::Mutex<Again>,
}

#[derive(Debug, Default)]
struct Again {
    last: Option<Instant>,
    attempt: u32,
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

    /// The Server refused to register the worker again.
    pub(crate) fn refused(&self) -> bool {
        self.refused.load(Ordering::SeqCst)
    }
}

impl Worker {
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
        again.attempt = match again.last {
            Some(last) if last.elapsed() < MEMORY => again.attempt.saturating_add(1),
            _ => 0,
        };
        let delay = wait_before(again.attempt);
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
        self.registrations.renewing.store(false, Ordering::SeqCst);
        again.last = Some(Instant::now());
        self.registrations.count.fetch_add(1, Ordering::SeqCst);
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
    fn only_an_unknown_worker_registers_again() {
        for (reason, expected) in [
            ("worker_not_registered", true),
            ("stale_worker_registration", false),
            ("worker_registration_superseded", false),
            ("unsupported_protocol_version", false),
        ] {
            let body = serde_json::json!({ "reason": reason }).to_string();
            let status = reqwest::StatusCode::CONFLICT;
            assert_eq!(unknown(&Error::Http { status, body }), expected, "{reason}");
        }
    }
}
