//! How long the Server has refused each kind of a worker's requests
//! (.github#911).

use super::*;
use tokio::time::Instant;

pub(super) const DEFAULT_TIMEOUT: Duration = Duration::from_secs(300);
const REPEAT_LOG: Duration = Duration::from_secs(60);

/// Counts each kind of request by itself: a worker whose heartbeats are
/// refused isn't well because its polls succeed. Any answer below 500 other
/// than 401 and 403 comes from a Server that has accepted the token. A 5xx
/// answer or a lost connection says nothing about the token.
#[derive(Debug)]
pub(super) struct RefusedToken {
    timeout: Duration,
    /// The Server accepted the worker's registration. A refusal before that
    /// stops the worker at once.
    accepted: AtomicBool,
    refused: Mutex<HashMap<&'static str, Refusal>>,
    stopping: Mutex<Option<Error>>,
    /// No request is tried again once the time is over.
    over: AtomicBool,
    expired: tokio::sync::Notify,
}

#[derive(Clone, Copy, Debug)]
struct Refusal {
    since: Instant,
    logged: Instant,
}

impl RefusedToken {
    pub(super) fn new(timeout: Duration) -> Self {
        Self {
            timeout,
            accepted: AtomicBool::new(false),
            refused: Mutex::default(),
            stopping: Mutex::new(None),
            over: AtomicBool::new(false),
            expired: tokio::sync::Notify::new(),
        }
    }

    pub(super) fn accept_registration(&self) {
        self.accepted.store(true, Ordering::SeqCst);
    }

    pub(super) fn answered(&self, route: &'static str, status: u16) {
        self.answered_at(route, status, Instant::now());
    }

    pub(super) fn answered_at(&self, route: &'static str, status: u16, now: Instant) {
        if !self.accepted.load(Ordering::SeqCst) {
            return;
        }
        let Ok(mut refused) = self.refused.lock() else {
            return;
        };
        if !matches!(status, 401 | 403) {
            if status < 500 {
                refused.remove(route);
            }
            return;
        }
        let first = !refused.contains_key(route);
        let refusal = refused.entry(route).or_insert(Refusal {
            since: now,
            logged: now,
        });
        let lasted = now.saturating_duration_since(refusal.since);
        if lasted >= self.timeout {
            if let Ok(mut stopping) = self.stopping.lock() {
                stopping.get_or_insert(Error::WorkerTokenRefused {
                    route: route.into(),
                    status,
                    refused_for: lasted,
                });
            }
            self.over.store(true, Ordering::SeqCst);
            self.expired.notify_one();
        } else if first || now.saturating_duration_since(refusal.logged) >= REPEAT_LOG {
            refusal.logged = now;
            tracing::error!(
                target: "durable_workflow::worker",
                route,
                http_status = status,
                refused_seconds = lasted.as_secs(),
                stops_after_seconds = self.timeout.as_secs(),
                "the Server refuses the worker's token; the worker tries again. Check ClientBuilder::worker_token or the shared ClientBuilder::token"
            );
        }
    }

    pub(super) fn take(&self) -> Option<Error> {
        self.stopping.lock().ok().and_then(|mut error| error.take())
    }

    /// Resolves once one kind of request has been refused for the whole time.
    pub(super) async fn expired(&self) -> Error {
        loop {
            self.expired.notified().await;
            if let Some(error) = self.take() {
                return error;
            }
        }
    }
}

impl Client {
    /// Whether a running worker tries a request again after `error`: a
    /// transient failure, or a refused token for as long as
    /// [`Worker::refused_token_timeout`] allows.
    pub(super) fn outlasts(&self, error: &Error) -> bool {
        worker_error_is_transient(error)
            || authentication_status(error).is_some()
                && self.refused_token.as_ref().is_some_and(|refused| {
                    refused.accepted.load(Ordering::SeqCst) && !refused.over.load(Ordering::SeqCst)
                })
    }
}
