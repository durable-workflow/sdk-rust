//! What a running worker logs about a Server that it can't reach
//! (.github#954): one line when it loses the Server and one when the Server
//! answers again, however many poll lanes notice it. An outage that lasts is
//! repeated as an error, after a minute and then every five minutes.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::{authentication_status, console, Error, OutageLog, Worker};

/// Shared by the lanes of one worker.
#[derive(Debug, Default)]
pub(crate) struct ServerLink {
    lost: Mutex<Option<Lost>>,
}

#[derive(Debug)]
struct Lost {
    since: Instant,
    log: OutageLog,
}

enum Line {
    First,
    StillLost(Duration),
}

impl ServerLink {
    fn failed(&self, now: Instant) -> Option<Line> {
        let mut lost = self.lost.lock().ok()?;
        match lost.as_mut() {
            Some(lost) => lost.log.failed(now).map(Line::StillLost),
            None => {
                let mut log = OutageLog::default();
                log.failed(now);
                *lost = Some(Lost { since: now, log });
                Some(Line::First)
            }
        }
    }

    fn answered(&self, now: Instant) -> Option<Duration> {
        let lost = self.lost.lock().ok()?.take()?;
        Some(now.saturating_duration_since(lost.since))
    }
}

impl Worker {
    /// A request of this running worker failed, and it tries again.
    pub(crate) fn log_server_lost(&self, error: &Error) {
        // The Server did answer, and a refused token has its own log lines.
        if self.run_stop.is_none() || authentication_status(error).is_some() {
            return;
        }
        match self.server_link.failed(Instant::now()) {
            Some(Line::First) => {
                tracing::warn!(
                    target: "durable_workflow::worker",
                    worker_id = %self.worker_id,
                    task_queue = %self.task_queue,
                    error = %error,
                    "the worker lost the Server; it tries again until the Server answers"
                );
                console::without_subscriber(|| {
                    format!("the Server doesn't answer; the worker keeps trying: {error}")
                });
            }
            Some(Line::StillLost(lasted)) => tracing::error!(
                target: "durable_workflow::worker",
                worker_id = %self.worker_id,
                task_queue = %self.task_queue,
                error = %error,
                outage_seconds = lasted.as_secs(),
                "Server outage continues; the worker is still retrying"
            ),
            None => {}
        }
    }

    /// The Server answered this worker.
    pub(crate) fn log_server_back(&self) {
        let Some(lasted) = self.server_link.answered(Instant::now()) else {
            return;
        };
        tracing::info!(
            target: "durable_workflow::worker",
            worker_id = %self.worker_id,
            task_queue = %self.task_queue,
            outage_seconds = lasted.as_secs_f64(),
            "the Server answers the worker again"
        );
        console::without_subscriber(|| "the Server answers again".to_owned());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_outage_has_a_first_line_and_repeats_as_an_error() {
        let link = ServerLink::default();
        let start = Instant::now();
        let at = |seconds| start + Duration::from_secs(seconds);
        let lines: Vec<_> = [0, 1, 59, 60, 61, 359, 360]
            .into_iter()
            .filter_map(|second| {
                link.failed(at(second)).map(|line| match line {
                    Line::First => (second, 0),
                    Line::StillLost(lasted) => (second, lasted.as_secs()),
                })
            })
            .collect();
        assert_eq!(lines, [(0, 0), (60, 60), (360, 360)]);
        assert_eq!(link.answered(at(400)), Some(Duration::from_secs(400)));
        assert_eq!(link.answered(at(401)), None);
        assert!(matches!(link.failed(at(402)), Some(Line::First)));
    }
}
