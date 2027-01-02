//! How long this worker holds a workflow task, and which requests it sends
//! again until then.

use super::*;

const REQUEST_BUDGET: Duration = Duration::from_secs(5);

/// The lease of a claimed workflow task. The clones of a claim share it, so a
/// renewal counts for all of them.
#[derive(Clone, Debug)]
pub(super) struct WorkflowLease(Arc<Mutex<Lease>>);

#[derive(Debug)]
struct Lease {
    /// By the Server's clock.
    expires_at: wire_time::Timestamp,
    /// By this worker's clock.
    until: tokio::time::Instant,
}

impl WorkflowLease {
    /// The lease that a poll brought. It arrived just now.
    pub(super) fn read(poll: &Value) -> Option<Self> {
        let until = poll_lease_deadline(poll, tokio::time::Instant::now())?;
        let expires_at = wire_time::parse_instant(poll["task"]["lease_expires_at"].as_str()?)?;
        Some(Self(Arc::new(Mutex::new(Lease { expires_at, until }))))
    }

    /// The Server moved the end of the lease. Only the difference counts, so the
    /// two clocks may differ.
    pub(super) fn renewed(&self, expires_at: &str) {
        let Some(expires_at) = wire_time::parse_instant(expires_at) else {
            return;
        };
        if let Ok(mut lease) = self.0.lock() {
            let longer = wire_time::until(expires_at, lease.expires_at);
            if let Some(until) = longer.and_then(|longer| lease.until.checked_add(longer)) {
                *lease = Lease { expires_at, until };
            }
        }
    }

    /// A time of the Server by this worker's clock. What is long over is now.
    pub(super) fn here(&self, server: wire_time::Timestamp) -> Option<tokio::time::Instant> {
        let lease = self.0.lock().ok()?;
        match wire_time::until(server, lease.expires_at) {
            Some(later) => lease.until.checked_add(later),
            None => lease
                .until
                .checked_sub(wire_time::until(lease.expires_at, server)?)
                .or_else(|| Some(tokio::time::Instant::now())),
        }
    }

    fn until(&self) -> Option<tokio::time::Instant> {
        self.0.lock().ok().map(|lease| lease.until)
    }
}

impl Client {
    /// Whether this client is executing a leased workflow task (either inside
    /// a managed worker loop or a single-poll claim with a task lease).
    pub(super) fn has_workflow_task_lease(&self) -> bool {
        self.worker_storage_admission.is_some() || self.workflow_lease.is_some()
    }

    /// Sends an idempotent workflow-task control request (`checkpoint`,
    /// `cancellation-scopes/{open,prepare,deliver}`, `deliver-cancellation`, or
    /// `history`). Each attempt is bounded by `REQUEST_BUDGET` so a connection
    /// that never answers is dropped and retried while the task lease lasts.
    pub(super) async fn workflow_task_post(
        &self,
        path: &str,
        protocol: &'static str,
        body: &Value,
    ) -> Result<Value> {
        let (mut tries, mut first) = (0, None);
        let mut once = self.worker_storage_admission.is_none();
        loop {
            let post = reqwest::Method::POST;
            let sent = self.request_json(post, path, RequestProtocol::Worker(protocol), Some(body));
            let sent = tokio::time::timeout(REQUEST_BUDGET, sent).await;
            let error = match sent.unwrap_or(Err(Error::Timeout)) {
                Ok(receipt) => return Ok(receipt),
                Err(error) => error,
            };
            if cooperative_cancellation::scope_child_completion_pending(&error) {
                return Err(error);
            }
            let again = std::mem::take(&mut once)
                && (matches!(error, Error::Timeout) || worker_operation_is_retryable(&error))
                || self.try_workflow_task_again(&error, path, &mut tries).await;
            if !again {
                return Err(after_report_resends(error, first));
            }
            first.get_or_insert(error);
        }
    }

    /// Sends a workflow-task control request: through `workflow_task_post` when
    /// holding a leased task, or once with a single retryable resend for direct
    /// `Client` calls under their caller-supplied timeout budget.
    pub(super) async fn workflow_task_or_direct_post(
        &self,
        path: &str,
        protocol: &'static str,
        body: &Value,
        retry_direct_once: bool,
    ) -> Result<Value> {
        if self.has_workflow_task_lease() {
            return self.workflow_task_post(path, protocol, body).await;
        }
        let send = || {
            self.request_json::<Value, _>(
                reqwest::Method::POST,
                path,
                RequestProtocol::Worker(protocol),
                Some(body),
            )
        };
        match send().await {
            Err(error) if retry_direct_once && worker_operation_is_retryable(&error) => {
                send().await
            }
            result => result,
        }
    }

    /// Records commands of a turn before its end. The Server knows a repeated
    /// request by its `checkpoint_id`.
    pub(super) async fn checkpoint_turn(
        &self,
        path: &str,
        protocol: &'static str,
        body: &Value,
    ) -> Result<Value> {
        self.workflow_task_post(path, protocol, body).await
    }

    /// When the lease of this client's workflow task ends, if it still runs.
    pub(super) fn workflow_lease_end(&self) -> Option<tokio::time::Instant> {
        let until = self.workflow_lease.as_ref()?.until()?;
        (until > tokio::time::Instant::now()).then_some(until)
    }

    /// Whether the lease of this client's workflow task is known to be over.
    pub(super) fn workflow_lease_is_over(&self) -> bool {
        let until = self.workflow_lease.as_ref().and_then(|lease| lease.until());
        until.is_some_and(|until| until <= tokio::time::Instant::now())
    }

    /// Waits until a worker may send a request for its workflow task again.
    /// Returns `false` if it shouldn't: the answer is final, the worker stops,
    /// or the lease or the time for the cleanup is over first. Without a known
    /// lease, `max_retries` applies.
    ///
    /// Giving up early costs more than a delay. The Server hands the task out
    /// again, and every local activity in it runs a second time.
    pub(super) async fn try_workflow_task_again(
        &self,
        error: &Error,
        path: &str,
        tries: &mut usize,
    ) -> bool {
        let Some(admission) = self.worker_storage_admission.as_ref() else {
            return false;
        };
        if !self.outlasts(error) || admission.policy.max_retries == 0 || admission.work_is_over() {
            return false;
        }
        *tries += 1;
        let delay = self
            .retry_after
            .honor(worker_poll_retry_delay(admission.policy, *tries))
            .max(Duration::from_millis(1));
        let next = tokio::time::Instant::now() + delay;
        let leased = self.workflow_lease_end().is_some_and(|end| next < end);
        if !(leased || *tries <= admission.policy.max_retries)
            || admission
                .workflow_completion_retry_deadline
                .is_some_and(|deadline| next >= deadline)
        {
            return false;
        }
        tracing::warn!(
            target: "durable_workflow::worker",
            path,
            error = %error,
            retry_in_ms = delay.as_millis() as u64,
            "the Server didn't take a request for a workflow task; sending it again"
        );
        tokio::select! {
            _ = server_retry_after::sleep(delay) => !admission.work_is_over(),
            _ = admission.wait_until_work_is_over() => false,
        }
    }
}
