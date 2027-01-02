//! Worker-held session routing. Session memory is never durable workflow state.

use crate::{
    percent_encode_path_segment, ActivityCall, AvroValue, Client, Error, RequestProtocol, Result,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Debug, Default)]
pub(super) struct SessionState {
    expires: Option<Instant>,
    /// When a running worker renews the lease.
    pub(super) renew_at: Option<Instant>,
    /// The latest activity of each open workflow that uses the session. `None` if no
    /// workflow has used it yet.
    used_by: Option<HashMap<String, Claim>>,
    receipt: Option<Value>,
    close_receipt: Option<Value>,
    /// This worker closed the session. Its running activities still hold their
    /// own claims, so they go on and report.
    closed_here: bool,
}

#[derive(Clone, Debug, PartialEq)]
struct Claim {
    task_id: String,
    attempt_id: String,
}

/// One worker's acknowledged session lease.
///
/// A running worker renews the lease also while no activity runs in the session. It
/// stops when the session is closed, its TTL is over, or every workflow that used
/// it here has ended. The session then ends with its lease.
///
/// Clones share lifecycle state. `active()` is a local lease hint, not authority
/// for an external side effect. Server fences activity completion. Replacement
/// holders must rebuild process-local resources rather than restore this handle.
#[derive(Clone, Debug)]
pub struct WorkerSession {
    client: Client,
    worker_id: String,
    options: WorkerSessionOptions,
    pub(super) state: Arc<Mutex<SessionState>>,
    operation: Arc<tokio::sync::Mutex<()>>,
}

impl WorkerSession {
    fn new(client: Client, worker_id: String, options: WorkerSessionOptions) -> Self {
        Self {
            client,
            worker_id,
            options,
            state: Arc::new(Mutex::new(SessionState::default())),
            operation: Arc::new(tokio::sync::Mutex::new(())),
        }
    }

    pub fn options(&self) -> &WorkerSessionOptions {
        &self.options
    }

    pub fn active(&self) -> bool {
        self.state
            .lock()
            .ok()
            .and_then(|state| state.expires)
            .is_some_and(|expires| Instant::now() < expires)
    }

    /// Last validated session snapshot, including holder and original TTL.
    pub fn snapshot(&self) -> Result<Option<Value>> {
        Ok(self
            .state
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?
            .receipt
            .clone())
    }

    pub async fn create(&self) -> Result<Value> {
        let _operation = self.operation.lock().await;
        if self
            .state
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?
            .close_receipt
            .is_some()
        {
            return Err(invalid("a closed session identity cannot be recreated"));
        }
        let asked = Instant::now();
        let response = self
            .client
            .create_worker_session(&self.worker_id, &self.options)
            .await;
        let response = self.settle(response, &["created", "reused", "reacquired"], asked)?;
        Ok(response)
    }

    /// Renew the holder lease without extending the original TTL.
    pub async fn renew(&self) -> Result<Value> {
        let _operation = self.operation.lock().await;
        if !self.active() {
            return Err(invalid(
                "cannot renew an uncreated, expired or closed local handle",
            ));
        }
        let asked = Instant::now();
        let response = self.request_renewal().await;
        self.settle(response, &["heartbeat_recorded"], asked)
    }

    async fn request_renewal(&self) -> Result<Value> {
        self.client
            .renew_worker_session(
                &self.worker_id,
                self.options.session_id(),
                self.options.lease_seconds,
            )
            .await
    }

    /// Renew the lease for a running worker if half of it is over. A Server that
    /// doesn't answer is asked again while the lease lasts.
    pub(super) async fn keep(&self) {
        let _operation = self.operation.lock().await;
        let asked = Instant::now();
        let Some(left) = self
            .renewal()
            .filter(|(renew_at, _)| *renew_at <= asked)
            .map(|(_, expires)| expires.saturating_duration_since(asked))
        else {
            return;
        };
        let limit = left.min(Duration::from_secs(10));
        let answer = tokio::time::timeout(limit, async {
            if self.is_over().await {
                return None;
            }
            Some(self.request_renewal().await)
        })
        .await
        .unwrap_or(Some(Err(Error::Timeout)));
        let Some(answer) = answer else { return };
        if let Err(error) = &answer {
            if crate::worker_operation_is_retryable(error) || self.client.outlasts(error) {
                if let Ok(mut state) = self.state.lock() {
                    state.renew_at = Some(Instant::now() + (left / 8).min(KEEP_INTERVAL));
                }
                return;
            }
        }
        if let Err(error) = self.settle(answer, &["heartbeat_recorded"], asked) {
            tracing::warn!(
                target: "durable_workflow::worker",
                session_id = self.options.session_id(),
                error = %error,
                "this worker lost a worker session; the Server didn't renew it"
            );
        }
    }

    /// Whether workflows used the session and all of them have ended. An activity
    /// that starts in it meanwhile keeps it.
    async fn is_over(&self) -> bool {
        let Some(used_by) = self.used_by() else {
            return false;
        };
        for (workflow, claim) in used_by {
            if !self.has_ended(&claim).await {
                return false;
            }
            self.forget(&workflow, &claim);
        }
        let Ok(mut state) = self.state.lock() else {
            return false;
        };
        let over = state.used_by.as_ref().is_some_and(HashMap::is_empty);
        if over {
            state.renew_at = None;
        }
        over
    }

    fn used_by(&self) -> Option<HashMap<String, Claim>> {
        self.state.lock().ok()?.used_by.clone()
    }

    /// Forget a workflow that has ended, unless it has started another activity here.
    fn forget(&self, workflow: &str, claim: &Claim) {
        if let Ok(mut state) = self.state.lock() {
            if let Some(used_by) = &mut state.used_by {
                if used_by.get(workflow) == Some(claim) {
                    used_by.remove(workflow);
                }
            }
        }
    }

    /// A run that continued as new has not ended its workflow. Nor does any other
    /// answer than these mean that it has.
    async fn has_ended(&self, claim: &Claim) -> bool {
        let Claim {
            task_id,
            attempt_id,
        } = claim;
        match self
            .client
            .activity_task_status(task_id, attempt_id, &self.worker_id)
            .await
        {
            Ok(status) => {
                status["run_closed_at"].is_string() && status["run_closed_reason"] != "continued"
            }
            Err(Error::ActivityTaskRejected(refusal)) => refusal.status == 404,
            Err(_) => false,
        }
    }

    /// When the lease of an active session is due, and when it ends.
    pub(super) fn renewal(&self) -> Option<(Instant, Instant)> {
        let state = self.state.lock().ok()?;
        let expires = state.expires.filter(|expires| Instant::now() < *expires)?;
        Some((state.renew_at?, expires))
    }

    /// Close the session after its activities drain. Duplicate close reuses its receipt.
    ///
    /// An activity can close its own session, best as its last step: it still reports
    /// its end, but the Server renews its lease no more and takes no heartbeats from it.
    pub async fn close(&self, reason: &str) -> Result<Value> {
        let _operation = self.operation.lock().await;
        if let Some(receipt) = self
            .state
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?
            .close_receipt
            .clone()
        {
            return Ok(receipt);
        }
        self.state
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?
            .closed_here = true;
        self.invalidate()?;
        let response = self
            .client
            .close_worker_session(&self.worker_id, self.options.session_id(), reason)
            .await?;
        // The sessions of a stopping worker stay open for the next one. A session
        // whose lease ran out before has already expired.
        self.validate_receipt(
            &response,
            &["closed", "already_closed"],
            &["closed", "orphaned", "expired"],
        )?;
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?;
        state.receipt = Some(response["session"].clone());
        state.close_receipt = Some(response.clone());
        // An answer to an earlier renewal may have come in between.
        state.closed_here = true;
        state.expires = None;
        Ok(response)
    }

    pub(super) fn closed_here(&self) -> bool {
        self.state.lock().is_ok_and(|state| state.closed_here)
    }

    /// Whether an activity in this session may go on and report.
    pub(super) fn usable(&self) -> bool {
        self.active() || self.closed_here()
    }

    /// Whether anything still uses the handle, or the session may still be held.
    fn is_needed(&self) -> bool {
        self.state
            .lock()
            .map(|state| {
                state.close_receipt.is_none()
                    && (Arc::strong_count(&self.state) > 1
                        || state
                            .expires
                            .is_some_and(|expires| Instant::now() < expires))
            })
            .unwrap_or(true)
    }

    fn invalidate(&self) -> Result<()> {
        self.state
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?
            .expires = None;
        Ok(())
    }

    fn validate_receipt(
        &self,
        receipt: &Value,
        outcomes: &[&str],
        statuses: &[&str],
    ) -> Result<()> {
        let session = &receipt["session"];
        if receipt["admitted"] != true
            || !receipt["outcome"]
                .as_str()
                .is_some_and(|outcome| outcomes.contains(&outcome))
            || session["session_id"].as_str() != Some(self.options.session_id())
            || session["namespace"].as_str() != Some(self.client.namespace.as_str())
            || session["lease_owner"].as_str() != Some(self.worker_id.as_str())
            || !session["status"]
                .as_str()
                .is_some_and(|status| statuses.contains(&status))
        {
            return Err(invalid(
                "Server did not acknowledge this session, namespace, holder and lifecycle outcome",
            ));
        }
        Ok(())
    }

    fn accept(&self, receipt: &Value, outcomes: &[&str], asked: Instant) -> Result<()> {
        self.validate_receipt(receipt, outcomes, &["active"])?;
        self.track_from(&receipt["session"], asked)?;
        Ok(())
    }

    fn settle(&self, result: Result<Value>, outcomes: &[&str], asked: Instant) -> Result<Value> {
        match result.and_then(|receipt| {
            self.accept(&receipt, outcomes, asked)?;
            Ok(receipt)
        }) {
            Ok(receipt) => Ok(receipt),
            Err(error) => {
                self.invalidate()?;
                Err(error)
            }
        }
    }

    pub(super) async fn wait_until_unavailable(&self) {
        while self.usable() {
            let delay = self
                .state
                .lock()
                .ok()
                .and_then(|state| state.expires)
                .map_or(Duration::MAX, |expires| {
                    expires.saturating_duration_since(Instant::now())
                })
                .min(Duration::from_millis(100));
            tokio::time::sleep(delay).await;
        }
    }

    /// Take a snapshot whose lease the Server renewed when the worker asked.
    pub(super) fn track_from(&self, affinity: &Value, asked: Instant) -> Result<()> {
        self.track(affinity, self.end(affinity, asked)?)
    }

    /// When a lease renewed at `asked` ends, or the session's TTL before that.
    /// The Server's times count only against each other, because its clock
    /// isn't this worker's.
    fn end(&self, affinity: &Value, asked: Instant) -> Result<Instant> {
        let time = |field: &str| {
            affinity[field]
                .as_str()
                .and_then(crate::wire_time::parse_instant)
                .ok_or_else(|| invalid("session receipt requires valid lease and TTL deadlines"))
        };
        let (lease, ttl) = (time("lease_expires_at")?, time("ttl_expires_at")?);
        let over = crate::wire_time::until(lease, ttl).unwrap_or_default();
        self.options
            .lease_duration()
            .checked_sub(over)
            .filter(|left| !left.is_zero())
            .ok_or_else(|| invalid("session lease or TTL already expired"))
            .and_then(|left| {
                asked
                    .checked_add(left)
                    .ok_or_else(|| invalid("session deadline exceeds local clock range"))
            })
    }

    pub(super) fn track(&self, affinity: &Value, expires: Instant) -> Result<()> {
        if affinity["session_id"].as_str() != Some(self.options.session_id())
            || affinity["status"] != "active"
            || affinity["lease_owner"].as_str() != Some(self.worker_id.as_str())
            || affinity["queue"].as_str() != self.options.queue.as_deref()
            || affinity
                .get("namespace")
                .is_some_and(|namespace| namespace.as_str() != Some(self.client.namespace.as_str()))
        {
            return Err(invalid(
                "activity session affinity does not match the current holder and queue",
            ));
        }
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?;
        state.expires = Some(expires);
        state.renew_at = Instant::now().checked_add(self.options.lease_duration() / 2);
        state.receipt = Some(affinity.clone());
        if let Some(receipt) = &mut state.receipt {
            receipt["namespace"] = json!(self.client.namespace);
        }
        state.close_receipt = None;
        state.closed_here = false;
        Ok(())
    }
}

/// How long a running worker waits at most before it looks at its sessions again.
pub(super) const KEEP_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Clone, Debug, Deserialize)]
pub(super) struct SessionActivityTask {
    #[serde(flatten)]
    pub(super) task: crate::ActivityTask,
    #[serde(
        default,
        deserialize_with = "crate::activity_retry::deserialize_policy"
    )]
    pub(super) retry_policy: Option<Value>,
    #[serde(default)]
    pub(super) worker_session: Option<Value>,
    #[serde(skip)]
    pub(super) activity_lease: Option<Arc<crate::activity_lease::authority::Lease>>,
    #[serde(skip)]
    pub(super) heartbeat_resume: crate::activity_checkpoint::HeartbeatResume,
    /// When the delivered lease ends, measured from the poll's reply. Bounds
    /// settlement retries when no maintained lease authority does.
    #[serde(skip)]
    pub(super) lease_deadline: Option<tokio::time::Instant>,
}

pub(super) struct ActivityInvocation {
    pub(super) worker_session: Option<WorkerSession>,
    pub(super) retry_info: crate::ActivityRetryInfo,
    pub(super) heartbeat_resume: crate::activity_checkpoint::HeartbeatResume,
}

#[cfg(test)]
impl ActivityInvocation {
    pub(super) fn unknown(attempt_number: u64) -> Self {
        Self {
            worker_session: None,
            retry_info: crate::ActivityRetryInfo::new(attempt_number, None),
            heartbeat_resume: Default::default(),
        }
    }
}

impl SessionActivityTask {
    pub(super) fn invocation(&self, worker_session: Option<WorkerSession>) -> ActivityInvocation {
        ActivityInvocation {
            worker_session,
            retry_info: crate::ActivityRetryInfo::new(
                self.task.attempt_number,
                self.retry_policy.clone(),
            ),
            heartbeat_resume: self.heartbeat_resume.clone(),
        }
    }
}

#[derive(Debug, Deserialize)]
pub(super) struct SessionPollResponse {
    #[serde(default)]
    pub(super) task: Option<SessionActivityTask>,
    #[serde(default)]
    poll_status: Option<String>,
    #[serde(default)]
    reason: Option<String>,
}

impl SessionPollResponse {
    pub(super) fn outcome(&self) -> crate::WorkerPollOutcome {
        crate::worker_poll_outcome(
            self.task.is_some(),
            self.poll_status.as_deref(),
            self.reason.as_deref(),
        )
    }

    pub(super) fn ordinary(self) -> crate::PollActivityTaskResponse {
        crate::PollActivityTaskResponse {
            task: self.task.map(|task| task.task),
            poll_status: self.poll_status,
            reason: self.reason,
        }
    }
}

impl crate::Worker {
    /// The most worker sessions that this worker holds at once. The default is 10.
    pub fn max_concurrent_worker_sessions(mut self, count: usize) -> Self {
        self.client.max_concurrent_worker_sessions = count.max(1);
        self
    }

    /// Additional resource requirements this worker can actually satisfy.
    pub fn capabilities<I, S>(mut self, capabilities: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.resource_capabilities = capabilities
            .into_iter()
            .map(|value| value.into().trim().to_owned())
            .collect();
        self.resource_capabilities.sort();
        self.resource_capabilities.dedup();
        self
    }

    /// Obtain a shared handle for this registered worker and immutable session options.
    pub fn worker_session(&self, mut options: WorkerSessionOptions) -> Result<WorkerSession> {
        self.require_session_registration()?;
        if options.queue.is_none() {
            options.queue = Some(self.task_queue.clone());
        }
        options.to_wire()?;
        if options.queue.as_deref() != Some(self.task_queue.as_str()) {
            return Err(invalid("session queue must match this worker"));
        }
        let mut sessions = self
            .sessions
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?;
        if let Some(session) = sessions.get(options.session_id()) {
            if session.options.to_wire()? != options.to_wire()? {
                return Err(invalid("session identity already has different options"));
            }
            return Ok(session.clone());
        }
        sessions.retain(|_, session| session.is_needed());
        if sessions.len() >= self.client.max_concurrent_worker_sessions {
            return Err(invalid("local worker session capacity exhausted"));
        }
        Ok(self.add_session(&mut sessions, options))
    }

    /// The handle of the session that the Server gave to this worker with an activity.
    /// That decides it: an ID whose session has ended can name a new one, which may
    /// have other options and has a slot, whatever this worker still holds.
    fn delivered_session(&self, options: WorkerSessionOptions) -> Result<WorkerSession> {
        let mut sessions = self
            .sessions
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?;
        if let Some(session) = sessions.get(options.session_id()) {
            if session.options.to_wire()? == options.to_wire()? {
                return Ok(session.clone());
            }
        }
        sessions.retain(|_, session| session.is_needed());
        Ok(self.add_session(&mut sessions, options))
    }

    fn add_session(
        &self,
        sessions: &mut HashMap<String, WorkerSession>,
        options: WorkerSessionOptions,
    ) -> WorkerSession {
        let session = WorkerSession::new(
            self.client.with_activity_lease_authority(None),
            self.worker_id.clone(),
            options,
        );
        sessions.insert(session.options.session_id.clone(), session.clone());
        session
    }

    pub(super) fn require_session_registration(&self) -> Result<()> {
        if !self.registered.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(invalid(
                "register the worker before acquiring session handles or tasks",
            ));
        }
        Ok(())
    }

    pub(super) fn track_session_task(
        &self,
        task: &SessionActivityTask,
    ) -> Result<Option<WorkerSession>> {
        let Some(affinity) = task
            .worker_session
            .as_ref()
            .filter(|value| !value.is_null())
        else {
            return Ok(None);
        };
        let options: WorkerSessionOptions = serde_json::from_value(affinity.clone())?;
        let session = self.delivered_session(options)?;
        let task = &task.task;
        if let (Some(workflow), Some(attempt)) = (&task.workflow_id, &task.activity_attempt_id) {
            let claim = Claim {
                task_id: task.task_id.clone(),
                attempt_id: attempt.clone(),
            };
            session
                .state
                .lock()
                .map_err(|_| Error::WorkflowStatePoisoned)?
                .used_by
                .get_or_insert_default()
                .insert(workflow.clone(), claim);
        }
        session.track_from(affinity, Instant::now())?;
        if let Some(authority) = &self.client.activity_lease_authority {
            authority.attach_session(Some(&session))?;
        }
        Ok(Some(session))
    }

    pub(super) fn session_available(&self) -> usize {
        self.sessions
            .lock()
            .map(|sessions| {
                self.client
                    .max_concurrent_worker_sessions
                    .saturating_sub(sessions.values().filter(|session| session.active()).count())
            })
            .unwrap_or(0)
    }

    /// Renews the leases of this worker's sessions until it's dropped.
    pub(super) async fn keep_worker_sessions(&self) -> std::convert::Infallible {
        loop {
            let held: Vec<_> = self
                .sessions
                .lock()
                .map(|sessions| sessions.values().cloned().collect())
                .unwrap_or_default();
            futures_util::future::join_all(held.iter().map(WorkerSession::keep)).await;
            let due = held.iter().filter_map(WorkerSession::renewal);
            let pause = due
                .map(|(renew_at, _)| renew_at.saturating_duration_since(Instant::now()))
                .fold(KEEP_INTERVAL, Duration::min);
            drop(held);
            tokio::time::sleep(pause.max(Duration::from_millis(10))).await;
        }
    }

    pub(super) async fn close_worker_sessions(&self) -> Result<()> {
        let sessions: Vec<_> = self
            .sessions
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?
            .values()
            .cloned()
            .collect();
        let mut first_error = None;
        for session in sessions {
            // Never issue a close for a handle that was not admitted to this holder.
            if session.snapshot()?.is_some() {
                match session.close("worker_shutdown").await {
                    // There's nothing to close then.
                    Err(error) if !no_longer_held(&error) => {
                        first_error.get_or_insert(error);
                    }
                    _ => {}
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

impl crate::ActivityContext {
    /// Session affinity and holder-local lifecycle for this remote activity.
    pub fn worker_session(&self) -> Option<&WorkerSession> {
        self.worker_session.as_ref()
    }
}

/// Whether the Server refused to close a session because another worker has it,
/// or because it doesn't exist any more.
fn no_longer_held(error: &Error) -> bool {
    let Error::Http { body, .. } = error else {
        return false;
    };
    serde_json::from_str::<Value>(body).is_ok_and(|body| {
        ["session_owner_mismatch", "session_not_found"]
            .iter()
            .any(|reason| body["reason"] == *reason)
    })
}

pub(super) fn settle_activity_heartbeat(
    session: &WorkerSession,
    result: Result<Value>,
    asked: Instant,
    task_id: &str,
    attempt_id: &str,
    owner: &str,
) -> Result<crate::ActivityHeartbeatResponse> {
    let result = result.and_then(|value| {
        if value["task_id"].as_str() != Some(task_id)
            || value["activity_attempt_id"].as_str() != Some(attempt_id)
            || value["lease_owner"].as_str() != Some(owner)
            || value["can_continue"] != true
            || value["heartbeat_recorded"] != true
            || value["cancel_requested"] != false
        {
            return Err(invalid(
                "activity heartbeat did not acknowledge this claim and session",
            ));
        }
        session.track_from(&value["worker_session"], asked)?;
        serde_json::from_value(value).map_err(Error::from)
    });
    result.map_err(|error| {
        let _ = session.invalidate();
        Error::ActivityExecutionAbandoned(error.to_string())
    })
}

/// Routing and lifetime options for one worker-held session.
///
/// When a worker stops, the next worker takes over its sessions, and has to rebuild
/// what the session holds locally. A session ends when its TTL is over, when all
/// workflows that used it have ended, or when your code closes it. An activity that
/// uses the ID later starts a new session, unless your code closed it. Options
/// don't create a session until the worker sends them to the Server.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkerSessionOptions {
    session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    connection: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    queue: Option<String>,
    #[serde(default)]
    requirements: Vec<String>,
    #[serde(default = "default_lease")]
    lease_seconds: u64,
    #[serde(default = "default_ttl")]
    ttl_seconds: u64,
    #[serde(default = "default_concurrency")]
    max_concurrent_activities: usize,
    #[serde(default = "default_true")]
    create_if_missing: bool,
    #[serde(default = "default_true")]
    allow_reacquire_after_failure: bool,
}

fn default_lease() -> u64 {
    120
}
fn default_ttl() -> u64 {
    1800
}
fn default_concurrency() -> usize {
    1
}
fn default_true() -> bool {
    true
}

impl WorkerSessionOptions {
    pub fn new(session_id: impl Into<String>) -> Self {
        Self {
            session_id: session_id.into().trim().to_owned(),
            connection: None,
            queue: None,
            requirements: Vec::new(),
            lease_seconds: default_lease(),
            ttl_seconds: default_ttl(),
            max_concurrent_activities: 1,
            create_if_missing: true,
            allow_reacquire_after_failure: true,
        }
    }

    pub fn session_id(&self) -> &str {
        &self.session_id
    }
    pub fn task_queue(&self) -> Option<&str> {
        self.queue.as_deref()
    }
    pub fn lease_duration(&self) -> Duration {
        Duration::from_secs(self.lease_seconds)
    }
    pub fn ttl_duration(&self) -> Duration {
        Duration::from_secs(self.ttl_seconds)
    }
    pub fn connection(mut self, connection: impl Into<String>) -> Self {
        self.connection = Some(connection.into().trim().to_owned());
        self
    }
    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = Some(queue.into().trim().to_owned());
        self
    }
    pub fn requirements<I, S>(mut self, requirements: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.requirements = requirements
            .into_iter()
            .map(|value| value.into().trim().to_owned())
            .collect();
        self.requirements.sort();
        self.requirements.dedup();
        self
    }
    pub fn lease_seconds(mut self, seconds: u64) -> Self {
        self.lease_seconds = seconds;
        self
    }
    pub fn ttl_seconds(mut self, seconds: u64) -> Self {
        self.ttl_seconds = seconds;
        self
    }
    pub fn max_concurrent_activities(mut self, count: usize) -> Self {
        self.max_concurrent_activities = count;
        self
    }
    pub fn create_if_missing(mut self, enabled: bool) -> Self {
        self.create_if_missing = enabled;
        self
    }
    pub fn allow_reacquire_after_failure(mut self, enabled: bool) -> Self {
        self.allow_reacquire_after_failure = enabled;
        self
    }

    pub fn to_wire(&self) -> Result<Value> {
        identifier("session_id", &self.session_id)?;
        for (field, value) in [("connection", &self.connection), ("queue", &self.queue)] {
            if let Some(value) = value {
                identifier(field, value)?;
            }
        }
        for requirement in &self.requirements {
            identifier("requirements", requirement)?;
        }
        if self.lease_seconds == 0
            || self.ttl_seconds == 0
            || self.max_concurrent_activities == 0
            || self.lease_seconds > i64::MAX as u64
            || self.ttl_seconds > i64::MAX as u64
            || self.max_concurrent_activities as u128 > i64::MAX as u128
        {
            return Err(invalid("lease, TTL and concurrency must be positive"));
        }
        let mut canonical = self.clone();
        canonical.requirements.sort();
        canonical.requirements.dedup();
        Ok(serde_json::to_value(canonical)?)
    }
}

fn invalid(message: &str) -> Error {
    Error::WorkerLoop(format!("invalid_worker_session: {message}"))
}

fn identifier(field: &str, value: &str) -> Result<()> {
    if value.trim().is_empty() || value.trim() != value || value.chars().count() > 255 {
        return Err(invalid(&format!(
            "{field} must be a canonical non-empty string of at most 255 characters"
        )));
    }
    Ok(())
}

pub(super) fn validate_resource_capability(value: &str) -> Result<()> {
    identifier("capabilities", value)?;
    if value.starts_with("prepared_local_")
        || value.starts_with("cancellation_scope")
        || matches!(
            value,
            "local_activities"
                | "worker_sessions"
                | "sticky_execution"
                | "cooperative_cancellation"
                | "timeout_cleanup"
        )
    {
        return Err(invalid(
            "the worker announces its built-in capabilities itself",
        ));
    }
    Ok(())
}

impl Client {
    /// Create, reuse or reacquire a session for this registered worker.
    ///
    /// Server owns admission, requirements, capacity and holder authority.
    /// An admitted reacquisition requires rebuilding worker-local resources.
    pub async fn create_worker_session(
        &self,
        worker_id: &str,
        options: &WorkerSessionOptions,
    ) -> Result<Value> {
        identifier("worker_id", worker_id)?;
        let mut body = options.to_wire()?;
        body["worker_id"] = json!(worker_id);
        self.request_json(
            reqwest::Method::POST,
            "/worker/sessions",
            RequestProtocol::DefaultWorker,
            Some(&body),
        )
        .await
    }

    /// Renew only the current session holder's lease. This does not extend TTL.
    pub async fn renew_worker_session(
        &self,
        worker_id: &str,
        session_id: &str,
        lease_seconds: u64,
    ) -> Result<Value> {
        identifier("worker_id", worker_id)?;
        identifier("session_id", session_id)?;
        if lease_seconds == 0 || lease_seconds > i64::MAX as u64 {
            return Err(invalid(
                "lease_seconds must be a positive signed 64-bit integer",
            ));
        }
        self.request_json(
            reqwest::Method::POST,
            &format!(
                "/worker/sessions/{}/heartbeat",
                percent_encode_path_segment(session_id)
            ),
            RequestProtocol::DefaultWorker,
            Some(&json!({"worker_id":worker_id,"lease_seconds":lease_seconds})),
        )
        .await
    }

    /// Close one holder's session. No worker can take it over then, unless the
    /// `reason` is `worker_shutdown`, which a worker gives when it stops.
    pub async fn close_worker_session(
        &self,
        worker_id: &str,
        session_id: &str,
        reason: &str,
    ) -> Result<Value> {
        identifier("worker_id", worker_id)?;
        identifier("session_id", session_id)?;
        self.request_json(
            reqwest::Method::DELETE,
            &format!(
                "/worker/sessions/{}",
                percent_encode_path_segment(session_id)
            ),
            RequestProtocol::DefaultWorker,
            Some(&json!({"worker_id":worker_id,"reason":reason})),
        )
        .await
    }
}

impl ActivityCall {
    /// Route this remote activity through a durable worker-session identity.
    ///
    /// The matching worker needs the session capability and its requirements.
    /// Options are validated before scheduling and checked during cold replay.
    pub fn in_worker_session(mut self, options: WorkerSessionOptions) -> Self {
        self.worker_session = Some(options);
        self
    }

    /// Decode this activity result directly from the lossless Avro value.
    ///
    /// A remote result that cannot bind to `O` returns [`Error::ResultDecoding`]
    /// and also fails the workflow task with `payload_type_mismatch`, whether or
    /// not the workflow handles that error. See
    /// [`PayloadTypeMismatch`](crate::PayloadTypeMismatch).
    pub async fn typed<O: serde::de::DeserializeOwned>(mut self) -> Result<O> {
        self.bound_result().await
    }

    /// Return the lossless Avro result of this activity call.
    pub async fn avro_value(mut self) -> Result<AvroValue> {
        std::future::poll_fn(|cx| std::pin::Pin::new(&mut self).poll_avro_value(cx)).await
    }
}

impl crate::ParallelCall {
    /// Route every activity leaf in this parallel group through one session.
    pub fn in_worker_session(mut self, options: WorkerSessionOptions) -> Self {
        self.worker_session = Some(options);
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_routing_and_lifetime_are_refused_before_dispatch() {
        for options in [
            WorkerSessionOptions::new(" "),
            WorkerSessionOptions::new("render").queue(" "),
            WorkerSessionOptions::new("render").connection(""),
            WorkerSessionOptions::new("render").requirements([""]),
            WorkerSessionOptions::new("render").lease_seconds(0),
            WorkerSessionOptions::new("render").ttl_seconds(0),
            WorkerSessionOptions::new("render").max_concurrent_activities(0),
        ] {
            assert!(
                matches!(options.to_wire(), Err(Error::WorkerLoop(message)) if message.starts_with("invalid_worker_session:"))
            );
        }
    }

    #[test]
    fn session_requirements_have_one_canonical_wire_identity() {
        let a =
            WorkerSessionOptions::new(" render ").requirements(["gpu:l4", "codec:av1", "gpu:l4"]);
        let b = WorkerSessionOptions::new("render").requirements(["codec:av1", "gpu:l4"]);
        assert_eq!(a, b);
        assert_eq!(a.to_wire().unwrap(), b.to_wire().unwrap());
        assert_eq!(
            a.to_wire().unwrap()["requirements"],
            json!(["codec:av1", "gpu:l4"])
        );
    }
}
