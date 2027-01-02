//! One activity's original identity and acknowledged runtime authority.

use super::MAX_REQUEST_WINDOW;
use crate::wire_time::{self, Timestamp};
use crate::{
    percent_encode_path_segment, wait_for_worker_stop, Client, Error, Result, WorkerSession,
};
use jiff::SignedDuration;
use serde_json::{json, Value};
use std::future::Future;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, OnceLock,
};
use std::time::Duration;
use tokio::sync::{oneshot, watch, Notify};
use tokio::time::Instant as Clock;

mod session;

fn lost(message: &str) -> Error {
    Error::ActivityExecutionAbandoned(format!("activity lease: {message}"))
}

fn timestamp(value: &Value) -> Result<Timestamp> {
    let text = value
        .as_str()
        .ok_or_else(|| lost("missing original UTC6 timing"))?;
    let date = wire_time::parse(text).ok_or_else(|| lost("invalid original UTC6 timing"))?;
    if wire_time::format(date.timestamp, date.offset_seconds, 6) != text {
        return Err(lost(
            "original timing must be UTC with six fractional digits",
        ));
    }
    Ok(date.timestamp)
}

fn duration(later: Timestamp, earlier: Timestamp) -> Result<Duration> {
    let value = wire_time::until(later, earlier).ok_or_else(|| lost("expired timing"))?;
    if value.is_zero() {
        return Err(lost("expired timing"));
    }
    Ok(value)
}

fn until(start: Clock, later: Timestamp, earlier: Timestamp) -> Result<Clock> {
    later_by(start, duration(later, earlier)?)
}

fn later_by(start: Clock, time: Duration) -> Result<Clock> {
    start
        .checked_add(time)
        .ok_or_else(|| lost("timing exceeds the local clock"))
}

fn interval(seconds: i64) -> Result<SignedDuration> {
    // Keep the former millisecond-representable bound on recorded intervals.
    seconds
        .checked_mul(1000)
        .map(|_| SignedDuration::from_secs(seconds))
        .ok_or_else(|| lost("heartbeat interval is out of range"))
}

#[derive(Debug)]
struct State {
    captured: Clock,
    /// `captured` by the Server's clock.
    server_time: Timestamp,
    lease_until: Clock,
    business_until: Option<Clock>,
    heartbeat_until: Option<Clock>,
    heartbeat_interval: Option<i64>,
    heartbeat_time: Option<Timestamp>,
    /// When the worker asked for the newest answer that it has read. Servers
    /// behind one address have clocks of their own, so their times don't say
    /// which answer is newer.
    asked: Clock,
    /// Length of the latest acknowledged lease grant; sizes the release reserve.
    grant: Duration,
    session: Option<session::Session>,
}

impl State {
    fn remaining(&self) -> Result<Duration> {
        let bound = self
            .business_until
            .into_iter()
            .chain(self.heartbeat_until)
            .chain(self.session.as_ref().and_then(session::Session::bound))
            .fold(self.lease_until, Clock::min);
        bound
            .checked_duration_since(Clock::now())
            .filter(|value| !value.is_zero())
            .ok_or_else(|| lost("original execution budget expired"))
    }

    /// Time kept back at the end of the lease to release an unrenewed claim:
    /// at most 10 s and at most a fifth of the latest grant.
    fn reserve(&self) -> Duration {
        RELEASE_RESERVE.min(self.grant / 5)
    }

    /// Lease time still usable for renewal attempts before the reserve.
    fn renewal_window(&self) -> Duration {
        self.lease_until
            .saturating_duration_since(Clock::now())
            .saturating_sub(self.reserve())
    }

    fn heartbeat_terms(
        task: &Value,
        deadlines: &Value,
    ) -> Result<(Option<Timestamp>, Option<i64>)> {
        let bound = deadlines
            .get("heartbeat")
            .filter(|value| !value.is_null())
            .map(timestamp)
            .transpose()?;
        let interval = task["retry_policy"]["heartbeat_timeout"]
            .as_i64()
            .filter(|value| *value > 0);
        if bound.is_some() && interval.is_none() {
            return Err(lost("missing recorded heartbeat interval"));
        }
        Ok((bound, interval))
    }

    /// `times.arrived` is when the poll's reply arrived. The reply's
    /// `server_time` is from just before that, however long the poll waited for
    /// a task. The reply's own time on the network isn't charged here. The first renewal
    /// measures from its own start, and [`State::unconfirmed`] covers a renewal
    /// that fails.
    ///
    /// An admission may come from another Server, with a clock of its own. The
    /// activity's limits count from its answer, so that the worker ends no
    /// function before the Server does. The lease counts from the request, so
    /// that the worker never holds the activity longer than the Server says.
    fn delivery(
        task: &Value,
        server_time: &Value,
        worker: &str,
        namespace: &str,
        times: &crate::PollTimes,
    ) -> Result<Self> {
        let polled = timestamp(server_time)?;
        let (server_time, captured, leased) = match &times.admission {
            Some(admission) => (admission.at, admission.answered, admission.asked),
            None => (polled, times.arrived, times.arrived),
        };
        let lease_expiry = timestamp(&task["lease_expires_at"])?;
        let grant = duration(lease_expiry, server_time)?;
        if grant > Duration::from_secs(86_400) {
            return Err(lost("invalid original lease duration"));
        }
        let empty = json!({});
        let deadlines = task.get("deadlines").unwrap_or(&empty);
        if !deadlines.is_object() {
            return Err(lost("invalid original deadline map"));
        }
        let mut business_deadline = None;
        for name in ["start_to_close", "schedule_to_close", "run", "execution"] {
            if let Some(value) = deadlines.get(name).filter(|value| !value.is_null()) {
                let bound = timestamp(value)?;
                business_deadline = Some(
                    business_deadline.map_or(bound, |original: Timestamp| original.min(bound)),
                );
            }
        }
        let (heartbeat_deadline, heartbeat_interval) = Self::heartbeat_terms(task, deadlines)?;
        let state = Self {
            captured,
            server_time,
            lease_until: until(leased, lease_expiry, server_time)?,
            business_until: business_deadline
                .map(|bound| until(captured, bound, server_time))
                .transpose()?,
            heartbeat_until: heartbeat_deadline
                .map(|bound| until(captured, bound, server_time))
                .transpose()?,
            heartbeat_time: heartbeat_deadline
                .zip(heartbeat_interval)
                .map(|(bound, seconds)| {
                    bound
                        .checked_sub(interval(seconds)?)
                        .ok()
                        .ok_or_else(|| lost("heartbeat timing underflow"))
                })
                .transpose()?,
            heartbeat_interval,
            asked: captured,
            grant,
            session: session::Session::delivery(task, polled, times.arrived, worker, namespace)?,
        };
        state.remaining()?;
        Ok(state)
    }

    /// The first renewal failed, so nothing shows how long the poll's reply was
    /// on its way. End the lease as if the Server had granted it when the poll
    /// was sent, unless that has already passed: then the poll waited for a
    /// task, and the lease from its reply is the better estimate.
    fn unconfirmed(&mut self, sent: Clock) {
        if let Some(cautious) = sent.checked_add(self.grant) {
            if cautious > Clock::now() {
                self.lease_until = self.lease_until.min(cautious);
            }
        }
    }

    /// Whether an answer is the newest so far. An older one that arrives late
    /// changes no lease.
    fn newest(&mut self, asked: Clock) -> Result<bool> {
        self.remaining()?;
        if asked < self.captured || asked > Clock::now() {
            return Err(lost("an answer to a request outside this claim"));
        }
        let newest = asked >= self.asked;
        self.asked = self.asked.max(asked);
        Ok(newest)
    }

    /// The lease as the newest answer has it, also if that is less than before.
    fn lease(&mut self, reply: &Value, server: Timestamp, asked: Clock) -> Result<()> {
        let expiry = timestamp(&reply["lease_expires_at"])?;
        let grant = duration(expiry, server)?;
        if grant > Duration::from_secs(86_400) {
            return Err(lost("invalid lease duration"));
        }
        if let Some(session) = &mut self.session {
            session.acknowledge(&reply["worker_session"], server, asked)?;
        }
        self.lease_until = until(asked, expiry, server)?;
        self.grant = grant;
        Ok(())
    }

    /// A heartbeat whose own answer didn't arrive. It was recorded before this
    /// answer, so it counts for one interval from the request at most.
    fn observe_progress(&mut self, reply: &Value, server: Timestamp, asked: Clock) -> Result<()> {
        let (Some(seconds), Ok(progress), Ok(deadline)) = (
            self.heartbeat_interval,
            timestamp(&reply["last_heartbeat_at"]),
            timestamp(&reply["heartbeat_deadline_at"]),
        ) else {
            return Ok(());
        };
        let interval = interval(seconds)?;
        if self.heartbeat_time == Some(progress)
            || deadline <= server
            || deadline.duration_since(progress) != interval
        {
            return Ok(());
        }
        let left = duration(deadline, server)?.min(interval.unsigned_abs());
        self.heartbeat_time = Some(progress);
        self.heartbeat_until = self.heartbeat_until.max(Some(later_by(asked, left)?));
        Ok(())
    }

    fn renewal(&mut self, reply: &Value, asked: Clock) -> Result<()> {
        if !self.newest(asked)? {
            return Ok(());
        }
        let server = timestamp(&reply["server_time"])?;
        self.lease(reply, server, asked)?;
        self.observe_progress(reply, server, asked)?;
        self.remaining().map(|_| ())
    }

    fn progress(&mut self, reply: &Value, asked: Clock) -> Result<()> {
        let newest = self.newest(asked)?;
        let progress = timestamp(&reply["last_heartbeat_at"])?;
        if newest {
            self.lease(reply, progress, asked)?;
            self.heartbeat_time = Some(progress);
        }
        if let Some(seconds) = self.heartbeat_interval {
            let bound = later_by(asked, interval(seconds)?.unsigned_abs())?;
            self.heartbeat_until = self.heartbeat_until.max(Some(bound));
        }
        self.remaining().map(|_| ())
    }
}

#[derive(Debug)]
pub(crate) struct Authority {
    client: Client,
    task_id: String,
    attempt_id: String,
    owner: String,
    identity: Value,
    state: Mutex<State>,
    active: AtomicBool,
    /// The Server ended the claim because the activity was cancelled.
    cancelled: AtomicBool,
    drain_deadline: OnceLock<Arc<OnceLock<Clock>>>,
    changed: Notify,
    /// The details of the newest heartbeat, if the Server hasn't answered it.
    missed_heartbeat: watch::Sender<Option<Arc<Value>>>,
    /// Latest transient renewal failure, named in a release report.
    last_failure: Mutex<Option<String>>,
    /// Set when the Worker gave the claim up because renewal did not recover.
    release: Mutex<Option<String>>,
    released: AtomicBool,
}

impl Authority {
    fn delivery(
        client: &Client,
        wire: &Value,
        worker: &str,
        queue: &str,
        times: &crate::PollTimes,
    ) -> Result<Self> {
        let task = &wire["task"];
        for name in [
            "task_id",
            "workflow_id",
            "run_id",
            "activity_execution_id",
            "activity_attempt_id",
            "lease_owner",
            "task_queue",
        ] {
            if !task[name].as_str().is_some_and(|value| {
                !value.trim().is_empty() && value.trim() == value && value.chars().count() <= 255
            }) {
                return Err(lost("missing or malformed original activity identity"));
            }
        }
        if task["lease_owner"].as_str() != Some(worker)
            || task["task_queue"].as_str() != Some(queue)
            || task
                .get("namespace")
                .is_some_and(|value| value.as_str() != Some(client.namespace.as_str()))
            || task["attempt_number"]
                .as_u64()
                .is_none_or(|value| value == 0)
            || task
                .get("attempt_id")
                .is_some_and(|alias| !alias.is_null() && *alias != task["activity_attempt_id"])
        {
            return Err(lost(
                "activity claim changed owner, queue, namespace or attempt",
            ));
        }
        let mut base = client.clone();
        base.activity_lease_authority = None;
        Ok(Self {
            client: base,
            task_id: task["task_id"].as_str().unwrap().to_owned(),
            attempt_id: task["activity_attempt_id"].as_str().unwrap().to_owned(),
            owner: worker.to_owned(),
            identity: json!({"workflow_task_id":task["task_id"],"workflow_instance_id":task["workflow_id"],
                "workflow_run_id":task["run_id"],"activity_execution_id":task["activity_execution_id"],
                "activity_attempt_id":task["activity_attempt_id"],"attempt_number":task["attempt_number"],"lease_owner":worker}),
            state: Mutex::new(State::delivery(
                task,
                &wire["server_time"],
                worker,
                &client.namespace,
                times,
            )?),
            active: AtomicBool::new(true),
            cancelled: AtomicBool::new(false),
            drain_deadline: OnceLock::new(),
            changed: Notify::new(),
            missed_heartbeat: watch::Sender::new(None),
            last_failure: Mutex::new(None),
            release: Mutex::new(None),
            released: AtomicBool::new(false),
        })
    }

    fn invalidate(&self, message: &str) -> Error {
        self.active.store(false, Ordering::SeqCst);
        self.changed.notify_waiters();
        lost(message)
    }

    fn remaining(&self) -> Result<Duration> {
        if !self.active.load(Ordering::SeqCst) || self.stopping() {
            return Err(self.invalidate("callback settled, claim lost or worker stopping"));
        }
        self.state
            .lock()
            .map_err(|_| lost("claim state poisoned"))?
            .remaining()
            .map_err(|error| self.invalidate(&error.to_string()))
    }

    fn stopping(&self) -> bool {
        self.client
            .worker_storage_admission
            .as_ref()
            .is_some_and(|value| value.stop.load(Ordering::SeqCst))
            && self
                .drain_deadline
                .get()
                .and_then(|deadline| deadline.get())
                .is_none()
    }

    /// After hydration, an admitted activity keeps its lease during graceful
    /// drain. The poller bounds the drain and drops the claim on timeout.
    pub(crate) fn admit(&self, drain_deadline: Option<&Arc<OnceLock<Clock>>>) -> Result<()> {
        self.remaining()?;
        if let Some(deadline) = drain_deadline {
            self.drain_deadline.get_or_init(|| Arc::clone(deadline));
        }
        Ok(())
    }

    /// Time left on the acknowledged lease while this claim is still held.
    pub(crate) fn lease_left(&self) -> Option<Duration> {
        if !self.active.load(Ordering::SeqCst) {
            return Some(Duration::ZERO);
        }
        self.state
            .lock()
            .ok()
            .map(|state| state.lease_until.saturating_duration_since(Clock::now()))
    }

    pub(crate) fn attach_session(&self, handle: Option<&WorkerSession>) -> Result<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| lost("claim state poisoned"))?;
        match (&mut state.session, handle) {
            (Some(session), Some(handle)) => session.attach(handle),
            (None, None) => Ok(()),
            _ => Err(self.invalidate("required session is unavailable")),
        }
    }

    pub(crate) fn refresh_delivery_session(&self, task: &mut Value) -> Result<()> {
        self.remaining()?;
        let state = self
            .state
            .lock()
            .map_err(|_| lost("claim state poisoned"))?;
        if let Some(session) = &state.session {
            task["worker_session"] = session.snapshot().clone();
        }
        Ok(())
    }

    pub(crate) fn governs(&self, path: &str) -> bool {
        (path.starts_with("/worker/activity-tasks/")
            && ["/complete", "/fail", "/heartbeat", "/renew-lease"]
                .iter()
                .any(|action| path.ends_with(action)))
            || path == "/external-payloads/v1"
    }

    pub(crate) fn check(&self, path: &str, body: Option<&Value>) -> Result<()> {
        if !self.governs(path) {
            return Ok(());
        }
        self.remaining()?;
        if path.starts_with("/worker/activity-tasks/") {
            let prefix = format!(
                "/worker/activity-tasks/{}/",
                percent_encode_path_segment(&self.task_id)
            );
            if !path.starts_with(&prefix)
                || body.is_none_or(|body| {
                    body["activity_attempt_id"].as_str() != Some(self.attempt_id.as_str())
                        || body["lease_owner"].as_str() != Some(self.owner.as_str())
                })
            {
                return Err(self.invalidate("publication changed its original claim identity"));
            }
        }
        Ok(())
    }

    /// Ends when the claim is lost, with the reason.
    async fn lost(&self) -> Error {
        let stopped = self.stopped();
        tokio::pin!(stopped);
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let remaining = match self.remaining() {
                Ok(remaining) => remaining,
                Err(error) => return error,
            };
            tokio::select! {
                biased;
                () = &mut stopped => return self.invalidate("worker stopping"),
                () = tokio::time::sleep(remaining) => {}
                () = &mut changed => {}
            }
        }
    }

    /// Ends when the worker stops without waiting for this activity.
    async fn stopped(&self) {
        match &self.client.worker_storage_admission {
            Some(admission) => {
                wait_for_worker_stop(&admission.stop).await;
                if !self.stopping() {
                    std::future::pending::<()>().await;
                }
            }
            None => std::future::pending::<()>().await,
        }
    }

    pub(crate) async fn protect<T>(&self, operation: impl Future<Output = Result<T>>) -> Result<T> {
        tokio::select! {
            biased;
            error = self.lost() => Err(error),
            value = operation => { self.remaining()?; value }
        }
    }

    /// Runs an activity while its claim lasts. A cancelled one goes on to its
    /// end, unless `drop_cancelled`: it holds no claim that another attempt
    /// could get, and it reports nothing any more.
    pub(crate) async fn protect_activity<T>(
        &self,
        operation: impl Future<Output = Result<T>>,
        drop_cancelled: bool,
    ) -> Result<T> {
        tokio::pin!(operation);
        let lost = tokio::select! {
            biased;
            error = self.lost() => error,
            value = &mut operation => { self.remaining()?; return value; }
        };
        if drop_cancelled || !self.cancelled() || self.stopping() {
            return Err(lost);
        }
        tokio::select! {
            biased;
            () = self.stopped() => Err(lost),
            value = operation => value,
        }
    }

    /// The Server cancelled this activity, so nothing it reports counts.
    pub(crate) fn cancel(&self) -> Error {
        self.cancelled.store(true, Ordering::SeqCst);
        self.invalidate("the activity was cancelled")
    }

    pub(crate) fn cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    /// Keeps a heartbeat without an answer, unless a newer one is kept already.
    pub(crate) fn miss_heartbeat(&self, details: Value) {
        self.missed_heartbeat.send_if_modified(|missed| {
            let first = missed.is_none();
            missed.get_or_insert_with(|| Arc::new(details));
            first
        });
    }

    /// Puts a newer heartbeat in the place of one without an answer, if there is one.
    pub(crate) fn replace_missed_heartbeat(&self, details: &Value) -> bool {
        self.missed_heartbeat.send_if_modified(|missed| {
            let waits = missed.is_some();
            if waits {
                *missed = Some(Arc::new(details.clone()));
            }
            waits
        })
    }

    /// Waits for a heartbeat without an answer.
    pub(crate) async fn missed_heartbeat(&self) -> Arc<Value> {
        let mut missed = self.missed_heartbeat.subscribe();
        let missed = missed.wait_for(Option::is_some).await;
        // The sender lives as long as this claim.
        missed
            .ok()
            .and_then(|details| details.clone())
            .unwrap_or_default()
    }

    /// The Server has answered this heartbeat.
    pub(crate) fn settle_missed_heartbeat(&self, answered: &Arc<Value>) {
        self.missed_heartbeat.send_if_modified(|missed| {
            let same = missed
                .as_ref()
                .is_some_and(|details| Arc::ptr_eq(details, answered));
            if same {
                *missed = None;
            }
            same
        });
    }

    /// The Server ended the claim for another reason than a cancellation.
    pub(crate) fn lose(&self, reason: &str) -> Error {
        self.invalidate(reason)
    }

    pub(crate) fn holds(&self) -> bool {
        self.remaining().is_ok()
    }

    pub(crate) fn task_id(&self) -> &str {
        &self.task_id
    }

    /// Whether a request after the end of the activity is sent again after `error`.
    pub(crate) fn may_repeat(&self, error: &Error) -> bool {
        let stopping = self
            .client
            .worker_storage_admission
            .as_ref()
            .is_some_and(|admission| admission.stop.load(Ordering::SeqCst));
        !stopping && self.client.outlasts(error)
    }

    pub(crate) async fn status(&self) -> Result<Value> {
        self.client
            .activity_task_status(&self.task_id, &self.attempt_id, &self.owner)
            .await
    }

    /// A time of the Server after this delivery, by this worker's clock.
    pub(crate) fn here(&self, server: Timestamp) -> Option<Clock> {
        let state = self.state.lock().ok()?;
        until(state.captured, server, state.server_time).ok()
    }

    pub(crate) async fn acknowledge_stop(&self, request_id: &str) -> Result<()> {
        self.client
            .acknowledge_activity_cancellation(
                &self.task_id,
                &self.attempt_id,
                &self.owner,
                request_id,
            )
            .await
            .map(|_| ())
    }

    pub(crate) fn progress(&self, reply: &Value, started: Clock) -> Result<()> {
        if reply["cancel_requested"] == true {
            return Err(self.cancel());
        }
        self.remaining()?;
        if reply["heartbeat_recorded"] != true
            || reply["can_continue"] != true
            || reply["cancel_requested"] != false
            || reply.get("reason").is_some_and(|value| !value.is_null())
            || reply["task_id"].as_str() != Some(self.task_id.as_str())
            || reply["activity_attempt_id"].as_str() != Some(self.attempt_id.as_str())
            || reply["lease_owner"].as_str() != Some(self.owner.as_str())
        {
            return Err(self.invalidate("heartbeat did not acknowledge this original activity"));
        }
        let result = self
            .state
            .lock()
            .map_err(|_| lost("claim state poisoned"))?
            .progress(reply, started);
        result.map_err(|error| self.invalidate(&error.to_string()))?;
        self.changed.notify_waiters();
        Ok(())
    }

    fn closed_its_session(&self) -> bool {
        self.state.lock().is_ok_and(|state| {
            state
                .session
                .as_ref()
                .is_some_and(session::Session::closed_here)
        })
    }

    /// Ask the Server to extend this claim once. `Ok(false)` reports a
    /// transient failure: the claim stays valid under its last acknowledged
    /// grant and the caller retries within that window.
    async fn renew(&self) -> Result<bool> {
        let started = Clock::now();
        let remaining = self.remaining()?;
        let window = self.window()?;
        if window.is_zero() {
            self.remaining()?;
            return Ok(false);
        }
        // Spend at most half of the remaining grant on one attempt, so a
        // stalled request still leaves time to retry, and never the release
        // reserve at the end of the lease.
        let budget = if remaining > RETRY_FLOOR {
            remaining / 2
        } else {
            remaining
        }
        .min(window)
        .min(MAX_REQUEST_WINDOW);
        let reply = self
            .client
            .renew_activity_task_lease(&self.task_id, &self.attempt_id, &self.owner, budget)
            .await;
        let transient = match &reply {
            Err(Error::Timeout) => Some("renew-lease timed out".to_owned()),
            Err(Error::Transport(error)) if error.is_timeout() => {
                Some("renew-lease timed out".to_owned())
            }
            Err(Error::Transport(error)) => Some(format!("renew-lease transport error: {error}")),
            Err(Error::ActivityTaskRejected(rejection))
                if rejection.status >= 500 || rejection.status == 429 =>
            {
                Some(format!("renew-lease returned HTTP {}", rejection.status))
            }
            Err(Error::Http { status, .. })
                if status.is_server_error() || status.as_u16() == 429 =>
            {
                Some(format!("renew-lease returned HTTP {}", status.as_u16()))
            }
            Err(error) if self.client.outlasts(error) => crate::authentication_status(error)
                .map(|status| format!("renew-lease returned HTTP {status}")),
            _ => None,
        };
        if let Some(cause) = transient {
            self.remaining()?;
            *self
                .last_failure
                .lock()
                .map_err(|_| lost("claim state poisoned"))? = Some(cause);
            return Ok(false);
        }
        let reply = match reply {
            Ok(value) => value,
            Err(Error::ActivityTaskRejected(refusal)) if refusal.cancel_requested => {
                return Err(self.cancel());
            }
            Err(Error::ActivityTaskRejected(refusal)) if self.closed_its_session() => {
                self.remaining()?;
                *self
                    .last_failure
                    .lock()
                    .map_err(|_| lost("claim state poisoned"))? = Some(refusal.reason);
                return Ok(false);
            }
            Err(error) => return Err(self.invalidate(&error.to_string())),
        };
        self.remaining()?;
        if reply["lease_renewed"] != true
            || reply["can_continue"] != true
            || reply["cancel_requested"] != false
            || reply["heartbeat_recorded"] != false
            || reply.get("reason").is_some_and(|value| !value.is_null())
            || self
                .identity
                .as_object()
                .unwrap()
                .iter()
                .any(|(key, value)| reply.get(key) != Some(value))
        {
            return Err(self.invalidate("renewal changed the original identity or authority"));
        }
        let result = self
            .state
            .lock()
            .map_err(|_| lost("claim state poisoned"))?
            .renewal(&reply, started);
        result.map_err(|error| self.invalidate(&error.to_string()))?;
        self.changed.notify_waiters();
        Ok(true)
    }

    fn window(&self) -> Result<Duration> {
        Ok(self
            .state
            .lock()
            .map_err(|_| lost("claim state poisoned"))?
            .renewal_window())
    }

    /// Renewal has failed and only the release reserve of the lease is left.
    fn release_due(&self, failures: u32) -> Result<bool> {
        Ok(failures > 0 && self.window()?.is_zero())
    }

    /// Stop holding a claim whose renewal did not recover. Publication and the
    /// callback end at once; [`Lease::settle_release`] reports it to the Server.
    fn give_up(&self) -> Error {
        let cause = self
            .last_failure
            .lock()
            .ok()
            .and_then(|cause| cause.clone())
            .unwrap_or_else(|| "renew-lease did not succeed".to_owned());
        if let Ok(mut release) = self.release.lock() {
            release.get_or_insert(cause);
        }
        self.invalidate("renewal did not recover before the release reserve; releasing the claim")
    }

    async fn maintain(&self, confirmed: bool) -> Result<()> {
        let mut failures: u32 = u32::from(!confirmed);
        loop {
            if self.release_due(failures)? {
                return Err(self.give_up());
            }
            let mut delay = if failures == 0 {
                (self.remaining()? / 3).min(retry_delay(failures))
            } else {
                // Retry at the backoff cadence, and wake when the reserve
                // starts so the release still fits inside the lease.
                retry_delay(failures).min(self.window()?)
            };
            if let Some(interval) = self
                .state
                .lock()
                .map_err(|_| lost("claim state poisoned"))?
                .heartbeat_interval
            {
                delay = delay.min(Duration::from_secs(interval as u64) / 3);
            }
            tokio::time::sleep(delay).await;
            failures = if self.renew().await? {
                0
            } else {
                failures.saturating_add(1)
            };
        }
    }
}

/// Smallest remaining grant that is still split between attempts.
const RETRY_FLOOR: Duration = Duration::from_millis(2);

/// Upper bound of the lease time kept back to release an unrenewed claim.
const RELEASE_RESERVE: Duration = Duration::from_secs(10);
/// Upper bound of the lease time that must remain when a release is sent.
const RELEASE_MARGIN: Duration = Duration::from_secs(1);

/// `failure.type` of a released claim. The Server records it as the attempt's
/// `exception_type`, so retry policies can match it.
pub(crate) const WORKER_LOST_TYPE: &str = "worker_lost";
/// `failure.class` of a released claim, recorded as `exception_class`.
pub(crate) const WORKER_LOST_CLASS: &str = "ActivityWorkerLost";

/// Renewal cadence: steady state after an acknowledged grant. After the
/// n-th consecutive failure (n from 0) the wait is drawn uniformly from
/// `[0, min(4 s, 250 ms * 2^n)]` (full jitter), the same in every SDK. The
/// caller also caps every wait so retries and the release fit in the lease.
fn retry_delay(failures: u32) -> Duration {
    match failures {
        0 => Duration::from_secs(30),
        failures => backoff_ceiling(failures).mul_f64(unit_random()),
    }
}

fn backoff_ceiling(failures: u32) -> Duration {
    Duration::from_millis(250 << failures.saturating_sub(1).min(4))
}

/// A uniform sample from `[0, 1)` from the OS random source behind UUID v4.
fn unit_random() -> f64 {
    let (bits, _) = uuid::Uuid::new_v4().as_u64_pair();
    (bits >> 11) as f64 / (1_u64 << 53) as f64
}

#[derive(Debug)]
pub(crate) struct Lease {
    pub(crate) authority: Arc<Authority>,
    maintenance: tokio::task::JoinHandle<()>,
}

struct MaintenanceExit(Arc<Authority>);
impl Drop for MaintenanceExit {
    fn drop(&mut self) {
        self.0.invalidate("lease-maintenance task stopped");
    }
}

impl Lease {
    pub(crate) async fn confirm(
        client: &Client,
        wire: &Value,
        worker: &str,
        queue: &str,
        times: crate::PollTimes,
    ) -> Result<Option<Arc<Self>>> {
        if wire["task"].is_null() {
            return Ok(None);
        }
        let authority = Arc::new(Authority::delivery(client, wire, worker, queue, &times)?);
        // A refusal or a changed identity still ends the claim before the
        // callback starts. A timeout, transport error, 429 or 5xx does not:
        // the poll's own grant stays valid, so the callback starts under it and
        // maintenance retries the renewal with backoff inside that grant.
        // Dropping the claim here would leave the Server holding a lease that
        // nobody settles until it expires (sdk-php#445).
        let confirmed = match authority.renew().await {
            Ok(confirmed) => confirmed,
            Err(error) => {
                if authority.cancelled() {
                    authority.confirm_stop().await;
                }
                return Err(error);
            }
        };
        if !confirmed {
            authority
                .state
                .lock()
                .map_err(|_| lost("claim state poisoned"))?
                .unconfirmed(times.sent);
        }
        if authority.release_due(u32::from(!confirmed))? {
            let error = authority.give_up();
            authority.send_release().await;
            return Err(error);
        }
        let maintained = Arc::clone(&authority);
        let (started_tx, started_rx) = oneshot::channel();
        let maintenance = tokio::spawn(async move {
            let _exit = MaintenanceExit(Arc::clone(&maintained));
            let _ = started_tx.send(());
            if let Err(error) = maintained.maintain(confirmed).await {
                maintained.invalidate(&error.to_string());
            }
        });
        let lease = Arc::new(Self {
            authority,
            maintenance,
        });
        // Poll the maintainer before callback entry. A newly spawned task can
        // remain in Tokio's non-stealable LIFO slot while its spawning task
        // blocks, even when another executor thread is available.
        started_rx.await.map_err(|_| {
            lease
                .authority
                .invalidate("lease-maintenance task stopped before callback entry")
        })?;
        lease.authority.remaining()?;
        Ok(Some(lease))
    }

    /// After the claim ended, release it through the Server if the Worker gave
    /// it up because renewal did not recover. Server refusals, expiry and
    /// worker shutdown send nothing.
    pub(crate) async fn settle_release(&self) {
        self.authority.send_release().await;
    }
}

impl Authority {
    /// Fail the attempt as retryable `worker_lost`, once.
    ///
    /// Callers invoke this only after the callback has confirmed stopped: it
    /// never started, or its future was dropped (activity callbacks run
    /// inline in the poll task, never spawned). A blocking callback can delay
    /// that drop, so the report is sent only while more than a margin of the
    /// lease is left. Otherwise nothing is sent and the Server records
    /// `lease_expired`; two executions of one attempt are never possible.
    async fn send_release(&self) {
        let Some(cause) = self.release.lock().ok().and_then(|cause| cause.clone()) else {
            return;
        };
        let Ok((lease_left, margin)) = self.state.lock().map(|state| {
            (
                state.lease_until.saturating_duration_since(Clock::now()),
                RELEASE_MARGIN.min(state.reserve() / 2),
            )
        }) else {
            return;
        };
        if lease_left <= margin {
            tracing::warn!(
                target: "durable_workflow::activity_lease",
                task_id = %self.task_id,
                activity_attempt_id = %self.attempt_id,
                "activity callback stopped too late to release its claim; the Server settles it at lease expiry"
            );
            return;
        }
        if self.released.swap(true, Ordering::SeqCst) {
            return;
        }
        let failure = json!({
            "type": WORKER_LOST_TYPE,
            "class": WORKER_LOST_CLASS,
            "non_retryable": false,
            "message": format!(
                "worker released activity attempt {} because its lease could not be renewed: {cause}",
                self.attempt_id
            ),
        });
        // `self.client` carries no lease authority, so this report is not
        // fenced by the claim it releases. The same report is resent after a
        // transient failure while more than the margin of the lease is left;
        // the Server answers a copy it already recorded as this attempt's own
        // failure.
        let mut failures = 0_u32;
        loop {
            let left = self
                .state
                .lock()
                .map(|state| state.lease_until.saturating_duration_since(Clock::now()))
                .unwrap_or_default();
            let reported = tokio::time::timeout(
                left,
                self.client.fail_activity_task_with_failure(
                    &self.task_id,
                    &self.attempt_id,
                    &self.owner,
                    failure.clone(),
                ),
            )
            .await;
            let error = match reported {
                Ok(Ok(_)) => return,
                Ok(Err(error)) => error,
                Err(_) => Error::Timeout,
            };
            if crate::activity_report_already_recorded(
                &error,
                crate::ActivityReport::Failed,
                &self.task_id,
                &self.attempt_id,
                &self.owner,
            ) {
                return;
            }
            failures = failures.saturating_add(1);
            let delay = crate::worker_outage_delay(failures);
            let left = self
                .state
                .lock()
                .map(|state| state.lease_until.saturating_duration_since(Clock::now()))
                .unwrap_or_default();
            if !self.client.outlasts(&error) || left <= margin + delay {
                tracing::warn!(
                    target: "durable_workflow::activity_lease",
                    task_id = %self.task_id,
                    activity_attempt_id = %self.attempt_id,
                    error = %self.client.worker_error_diagnostic(&error),
                    "could not release an unrenewable activity claim; the Server settles it at lease expiry"
                );
                return;
            }
            tokio::time::sleep(delay).await;
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.authority
            .invalidate("activity claim settled or abandoned");
        self.maintenance.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The Server's time `seconds` after the delivery, by the clock that the
    /// delivery came with.
    fn at(seconds: f64) -> Value {
        let base = timestamp(&json!("2030-01-01T00:00:00.000000Z")).unwrap();
        let time = base + SignedDuration::from_millis((seconds * 1000.0) as i64);
        json!(wire_time::format_micros(time))
    }

    fn polled(arrived: Clock) -> crate::PollTimes {
        crate::PollTimes {
            sent: arrived,
            arrived,
            admission: None,
        }
    }

    /// A lease of 60 s and a session of as long, with a heartbeat every 10 s.
    fn state(arrived: Clock) -> State {
        let mut session = crate::WorkerSessionOptions::new("session")
            .queue("queue")
            .to_wire()
            .unwrap();
        session["status"] = json!("active");
        session["lease_owner"] = json!("worker");
        session["lease_expires_at"] = at(60.0);
        session["ttl_expires_at"] = at(3600.0);
        let task = json!({"lease_expires_at": at(60.0), "worker_session": session,
            "retry_policy": {"heartbeat_timeout": 10}, "deadlines": {"heartbeat": at(10.0)}});
        State::delivery(&task, &at(0.0), "worker", "default", &polled(arrived)).unwrap()
    }

    /// An answer of a Server whose clock says `server`; the leases end at `expiry`.
    fn answer(state: &State, server: f64, expiry: f64) -> Value {
        let mut session = state.session.as_ref().unwrap().snapshot().clone();
        session["lease_expires_at"] = at(expiry);
        json!({"server_time": at(server), "lease_expires_at": at(expiry), "worker_session": session})
    }

    fn heartbeat(state: &State, server: f64, expiry: f64) -> Value {
        let mut reply = answer(state, server, expiry);
        reply["last_heartbeat_at"] = at(server);
        reply
    }

    fn ends(state: &State) -> [Clock; 3] {
        let session = state.session.as_ref().unwrap().bound().unwrap();
        [state.lease_until, session, state.heartbeat_until.unwrap()]
    }

    fn after(start: Clock, seconds: u64) -> Clock {
        start + Duration::from_secs(seconds)
    }

    #[test]
    fn a_server_whose_clock_is_behind_renews_the_activity_its_session_and_its_heartbeat() {
        let polled = Clock::now() - Duration::from_secs(6);
        let mut state = state(polled);
        // One second later by the worker's clock, and two seconds behind.
        let asked = after(polled, 1);
        state.renewal(&answer(&state, -1.0, 59.0), asked).unwrap();
        assert_eq!(
            ends(&state),
            [after(asked, 60), after(asked, 60), after(polled, 10)]
        );
        // The Servers take turns with the heartbeats and the renewals.
        for (second, server) in [(2, 2.0), (3, 1.0), (4, 4.0), (5, 3.0)] {
            let asked = after(polled, second);
            let reply = heartbeat(&state, server, server + 60.0);
            state.progress(&reply, asked).unwrap();
            assert_eq!(
                ends(&state),
                [after(asked, 60), after(asked, 60), after(asked, 10)]
            );
            let reply = answer(&state, server - 2.0, server + 58.0);
            state.renewal(&reply, asked).unwrap();
            assert_eq!(
                ends(&state),
                [after(asked, 60), after(asked, 60), after(asked, 10)]
            );
        }
    }

    #[test]
    fn an_admission_counts_the_lease_from_its_request_and_the_limits_from_its_answer() {
        let arrived = Clock::now() - Duration::from_secs(6);
        let (asked, answered) = (after(arrived, 1), after(arrived, 5));
        // Admitted by a clock that is behind and by one that is ahead.
        for clock in [-100.0, 100.0] {
            let mut times = polled(arrived);
            times.admission = Some(crate::activity_delivery::Admission {
                at: timestamp(&at(clock)).unwrap(),
                asked,
                answered,
            });
            let task = json!({"lease_expires_at": at(clock + 60.0),
                "retry_policy": {"heartbeat_timeout": 10},
                "deadlines": {"heartbeat": at(clock + 10.0), "start_to_close": at(clock + 30.0)}});
            let state = State::delivery(&task, &at(0.0), "worker", "default", &times).unwrap();
            assert_eq!(state.lease_until, after(asked, 60));
            assert_eq!(state.heartbeat_until, Some(after(answered, 10)));
            assert_eq!(state.business_until, Some(after(answered, 30)));
        }
    }

    #[test]
    fn a_renewal_by_a_server_whose_clock_is_ahead_takes_nothing_from_a_limit() {
        let arrived = Clock::now() - Duration::from_secs(6);
        let task =
            json!({"lease_expires_at": at(300.0), "deadlines": {"start_to_close": at(60.0)}});
        let mut state =
            State::delivery(&task, &at(0.0), "worker", "default", &polled(arrived)).unwrap();
        let asked = after(arrived, 1);
        let reply = json!({"server_time": at(6.0), "lease_expires_at": at(306.0)});
        state.renewal(&reply, asked).unwrap();
        assert_eq!(state.business_until, Some(after(arrived, 60)));
        assert_eq!(state.lease_until, after(asked, 300));
    }

    #[test]
    fn an_answer_that_arrives_after_a_newer_one_changes_no_lease() {
        let polled = Clock::now() - Duration::from_secs(6);
        let mut state = state(polled);
        let newer = after(polled, 3);
        state.renewal(&answer(&state, 3.0, 33.0), newer).unwrap();
        // The older answer promises more, by a clock that is ahead.
        let older = after(polled, 1);
        state.renewal(&answer(&state, 9.0, 69.0), older).unwrap();
        assert_eq!(
            ends(&state),
            [after(newer, 30), after(newer, 30), after(polled, 10)]
        );
        // An older heartbeat still shows progress, from when it was sent.
        let reply = heartbeat(&state, 9.0, 69.0);
        state.progress(&reply, older).unwrap();
        assert_eq!(
            ends(&state),
            [after(newer, 30), after(newer, 30), after(older, 10)]
        );
    }

    #[test]
    fn a_lease_that_the_server_shortens_counts() {
        let polled = Clock::now() - Duration::from_secs(6);
        let asked = after(polled, 2);
        let mut renewed = state(polled);
        renewed
            .renewal(&answer(&renewed, 2.0, 12.0), asked)
            .unwrap();
        assert_eq!(ends(&renewed)[..2], [after(asked, 10); 2]);
        let mut beaten = state(polled);
        let reply = heartbeat(&beaten, 2.0, 12.0);
        beaten.progress(&reply, asked).unwrap();
        assert_eq!(ends(&beaten)[..2], [after(asked, 10); 2]);
        // Taken back: it's over by the Server's clock, or by the worker's.
        for expiry in [2.0, 3.0] {
            let mut ended = state(polled);
            let reply = answer(&ended, 2.0, expiry);
            assert!(ended.renewal(&reply, asked).is_err());
        }
    }

    #[test]
    fn a_renewal_shows_a_heartbeat_whose_answer_was_lost_only_once() {
        let polled = Clock::now() - Duration::from_secs(6);
        let mut state = state(polled);
        for (second, until) in [(2, 12), (4, 12)] {
            let asked = after(polled, second);
            // Recorded by a clock that is two seconds ahead of the answering one.
            let mut reply = answer(&state, second as f64 - 2.0, 62.0);
            reply["last_heartbeat_at"] = at(1.0);
            reply["heartbeat_deadline_at"] = at(11.0);
            state.renewal(&reply, asked).unwrap();
            assert_eq!(ends(&state)[2], after(polled, until));
        }
    }

    #[test]
    fn renewal_backoff_uses_full_jitter_up_to_a_four_second_cap() {
        assert_eq!(retry_delay(0), Duration::from_secs(30));
        let ceilings = [250, 500, 1_000, 2_000, 4_000, 4_000, 4_000];
        for (failures, ceiling) in (1..).zip(ceilings) {
            assert_eq!(backoff_ceiling(failures), Duration::from_millis(ceiling));
            let samples: Vec<_> = (0..200).map(|_| retry_delay(failures)).collect();
            assert!(samples
                .iter()
                .all(|delay| *delay <= Duration::from_millis(ceiling)));
            // Full jitter spreads over the whole range, not just near the cap.
            assert!(samples
                .iter()
                .any(|delay| *delay < Duration::from_millis(ceiling / 2)));
        }
        assert_eq!(backoff_ceiling(u32::MAX), Duration::from_secs(4));
    }
}
