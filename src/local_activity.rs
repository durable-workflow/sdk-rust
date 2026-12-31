use super::*;
use crate::activity_retry::wait_after;
use crate::interceptors::CoreProgress;
use std::panic::AssertUnwindSafe;

mod failure_details;

const MAX_ATTEMPTS: u64 = 100;
const MAX_HEARTBEATS: usize = 1000;
/// A failed activity's report holds the details of all its heartbeats, and has to fit into one request.
const MAX_HEARTBEAT_BYTES: usize = crate::failure_reporting::REQUEST_BYTES / 2;
const LEASE_RENEWAL_INTERVAL: Duration = Duration::from_secs(1);
pub(super) const FAILURE_DETAILS_V1_MAX_BYTES: usize = 64 * 1024;

pub(super) fn failure_details_limit(capabilities: &Value) -> Option<usize> {
    let details = &capabilities["local_activities"]["command"]["failure_details"];
    if details["version"].as_u64() != Some(1) {
        return None;
    }
    usize::try_from(details["max_envelope_bytes"].as_u64()?)
        .ok()
        .filter(|limit| *limit > 0)
        .map(|limit| limit.min(FAILURE_DETAILS_V1_MAX_BYTES))
}

pub(super) fn failure_details_envelope(value: &AvroValue, limit: usize) -> Option<Value> {
    failure_details::encode(value, limit)
}

/// The start-to-close timeout of a local activity that sets no start-to-close,
/// schedule-to-close or heartbeat timeout. It matches Native's default for a
/// remote activity, so every new activity has a finite deadline
/// (durable-workflow/.github#528).
pub const DEFAULT_LOCAL_ACTIVITY_START_TO_CLOSE_TIMEOUT: Duration = Duration::from_secs(3600);

/// Retry and timeout settings for an activity executed by the workflow worker.
///
/// Local activities bypass the activity queue. They do not accept routing,
/// schedule-to-start timeouts, or remote activity cancellation policies.
/// Without any timeout, an attempt gets
/// [`DEFAULT_LOCAL_ACTIVITY_START_TO_CLOSE_TIMEOUT`]; an explicit timeout of
/// any kind replaces that default.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct LocalActivityOptions {
    pub retry_policy: Option<ActivityRetryPolicy>,
    pub start_to_close_timeout: Option<Duration>,
    pub schedule_to_close_timeout: Option<Duration>,
    pub heartbeat_timeout: Option<Duration>,
}

impl LocalActivityOptions {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn retry_policy(mut self, policy: ActivityRetryPolicy) -> Self {
        self.retry_policy = Some(policy);
        self
    }
    pub fn start_to_close_timeout(mut self, timeout: Duration) -> Self {
        self.start_to_close_timeout = Some(timeout);
        self
    }
    pub fn schedule_to_close_timeout(mut self, timeout: Duration) -> Self {
        self.schedule_to_close_timeout = Some(timeout);
        self
    }
    pub fn heartbeat_timeout(mut self, timeout: Duration) -> Self {
        self.heartbeat_timeout = Some(timeout);
        self
    }
    fn into_activity_options(self) -> ActivityOptions {
        let unbounded = self.start_to_close_timeout.is_none()
            && self.schedule_to_close_timeout.is_none()
            && self.heartbeat_timeout.is_none();
        ActivityOptions {
            retry_policy: self.retry_policy,
            start_to_close_timeout: if unbounded {
                Some(DEFAULT_LOCAL_ACTIVITY_START_TO_CLOSE_TIMEOUT)
            } else {
                self.start_to_close_timeout
            },
            schedule_to_close_timeout: self.schedule_to_close_timeout,
            heartbeat_timeout: self.heartbeat_timeout,
            ..ActivityOptions::default()
        }
    }
}

pub(super) fn validate(options: &ValidatedActivityOptions) -> Result<()> {
    let max_attempts = options
        .retry_policy
        .as_ref()
        .and_then(|policy| policy["max_attempts"].as_u64())
        .unwrap_or(1);
    if max_attempts > MAX_ATTEMPTS {
        return Err(Error::InvalidActivityOptions(ActivityOptionsError::new(
            ActivityOptionsErrorKind::InvalidMaxAttempts,
            Some("max_attempts"),
            "local activities support at most 100 attempts",
        )));
    }
    for seconds in [
        options.start_to_close_timeout,
        options.schedule_to_close_timeout,
        options.heartbeat_timeout,
    ]
    .into_iter()
    .flatten()
    .chain(options.retry_policy.iter().flat_map(|p| {
        p["backoff_seconds"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_u64)
    })) {
        if Instant::now()
            .checked_add(Duration::from_secs(seconds))
            .is_none()
        {
            return Err(Error::InvalidActivityOptions(ActivityOptionsError::new(
                ActivityOptionsErrorKind::TimeoutOverflow,
                Some("local_activity"),
                "local timing exceeds the monotonic clock range",
            )));
        }
    }
    Ok(())
}

impl WorkflowContext {
    /// Execute a registered activity in this workflow worker and record its outcome.
    ///
    /// Committed results are replayed without executing the callback. A worker
    /// lost before acknowledgment can execute the callback again, so side effects
    /// must be idempotent. Callbacks must yield to Tokio and avoid blocking work.
    #[track_caller]
    pub fn local_activity<T: Serialize>(
        &self,
        activity_type: impl Into<String>,
        args: T,
    ) -> ActivityCall {
        self.local_activity_with_options(activity_type, LocalActivityOptions::new(), args)
    }

    #[track_caller]
    pub fn local_activity_with_options<T: Serialize>(
        &self,
        activity_type: impl Into<String>,
        options: LocalActivityOptions,
        args: T,
    ) -> ActivityCall {
        let mut call =
            self.activity_with_options(activity_type, options.into_activity_options(), args);
        call.local = true;
        call
    }

    /// Lossless Avro result, including bytes and large integers.
    pub async fn local_activity_avro_value<T: Serialize>(
        &self,
        activity_type: impl Into<String>,
        args: T,
    ) -> Result<AvroValue> {
        self.local_activity_avro_value_with_options(
            activity_type,
            LocalActivityOptions::new(),
            args,
        )
        .await
    }

    pub async fn local_activity_avro_value_with_options<T: Serialize>(
        &self,
        activity_type: impl Into<String>,
        options: LocalActivityOptions,
        args: T,
    ) -> Result<AvroValue> {
        let mut call = self.local_activity_with_options(activity_type, options, args);
        call.source = None;
        std::future::poll_fn(|cx| Pin::new(&mut call).poll_avro_value(cx)).await
    }

    pub async fn local_activity_typed<I: Serialize, O: DeserializeOwned>(
        &self,
        activity_type: impl Into<String>,
        args: I,
    ) -> Result<O> {
        self.local_activity_typed_with_options(activity_type, LocalActivityOptions::new(), args)
            .await
    }

    pub async fn local_activity_typed_with_options<I: Serialize, O: DeserializeOwned>(
        &self,
        activity_type: impl Into<String>,
        options: LocalActivityOptions,
        args: I,
    ) -> Result<O> {
        let activity_type = activity_type.into();
        let result = self
            .local_activity_avro_value_with_options(activity_type.clone(), options, args)
            .await?;
        decode_caller_result(result, HandlerKind::Activity, &activity_type)
    }
}

#[derive(Debug)]
pub(super) struct Request {
    pub command_index: usize,
    /// The activity runs where a cancellation doesn't reach.
    pub shielded: bool,
    pub options: ValidatedActivityOptions,
    pub arguments: AvroValue,
    pub result: Arc<Mutex<Option<ActivityOutcome>>>,
    /// How far the workflow had read its message streams at this call.
    pub read: StreamPositions,
}

#[derive(Debug)]
pub(super) struct Heartbeats {
    active: bool,
    started: Instant,
    last: Instant,
    reports: Vec<Value>,
    capacity: usize,
    /// How many bytes of details still fit.
    room: usize,
    overflowed: bool,
    cancelled: bool,
}

impl Heartbeats {
    pub(super) fn captured_attempt() -> (Arc<Mutex<Self>>, impl Drop) {
        let now = Instant::now();
        let reports = Arc::new(Mutex::new(Self {
            active: true,
            started: now,
            last: now,
            reports: Vec::new(),
            capacity: MAX_HEARTBEATS,
            room: MAX_HEARTBEAT_BYTES,
            overflowed: false,
            cancelled: false,
        }));
        let close = CloseAttempt(reports.clone());
        (reports, close)
    }

    pub fn record<T: Serialize>(&mut self, details: T) -> Result<ActivityHeartbeatResponse> {
        if !self.active {
            return Ok(heartbeat_response(false));
        }
        if self.cancelled {
            return Err(Error::ActivityExecutionAbandoned(
                "the activity was cancelled".into(),
            ));
        }
        if self.reports.len() >= self.capacity {
            self.overflowed = true;
            return Err(Error::WorkerLoop(
                "local_activity_heartbeat_limit_exceeded: at most 1000 reports per local command"
                    .into(),
            ));
        }
        let details =
            encode_typed_envelope(&unencodable::heartbeat_details(&details)?, DEFAULT_CODEC)?;
        let size = serde_json::to_vec(&details)?.len();
        self.room = self.room.checked_sub(size).ok_or_else(|| {
            Error::Codec(format!(
                "payload_too_large: the heartbeats of a local activity can't hold more than {MAX_HEARTBEAT_BYTES} bytes in all"
            ))
        })?;
        let now = Instant::now();
        self.reports.push(
            json!({"elapsed_ms": millis(now.duration_since(self.started)), "details": details}),
        );
        self.last = now;
        Ok(heartbeat_response(true))
    }
}

fn heartbeat_response(active: bool) -> ActivityHeartbeatResponse {
    ActivityHeartbeatResponse {
        cancel_requested: false,
        heartbeat_recorded: active,
        can_continue: Some(active),
        reason: (!active).then(|| "local_activity_attempt_closed".into()),
        run_closed_reason: None,
        run_closed_at: None,
        lease_expires_at: None,
        last_heartbeat_at: None,
    }
}

struct CloseAttempt(Arc<Mutex<Heartbeats>>);
impl Drop for CloseAttempt {
    fn drop(&mut self) {
        if let Ok(mut heartbeats) = self.0.lock() {
            heartbeats.active = false;
        }
    }
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// How the workflow code ran in a workflow task.
#[allow(clippy::large_enum_variant)] // One per turn, and it's taken apart at once.
pub(super) enum WorkflowTurn {
    Decided(WorkflowTaskDecision),
    /// The claim is lost or uncertain. Another claim runs the workflow again.
    ClaimLost,
    /// A cancellation was requested before anything was decided. The workflow
    /// has to run again to take it.
    CancellationRequested(CancellationRequest),
    /// The Server has to record these commands before a local activity runs, and
    /// then the workflow runs again.
    Record(cooperative_cancellation::ScopePrefix),
}

enum LocalOutcome {
    Ended(Box<(Value, ActivityOutcome)>),
    ClaimLost,
    /// The activity didn't start, or it stopped because of the cancellation.
    Cancelled,
}

/// The workflow task that runs a turn's local activities.
struct LocalClaim<'a> {
    worker: &'a Worker,
    task: &'a WorkflowTask,
    /// Whether a cancellation request is news to this turn.
    listens: bool,
    request: Mutex<Option<CancellationRequest>>,
}

impl LocalClaim<'_> {
    /// Renews the claim, and takes note of a cancellation request.
    async fn renew(&self) -> Result<()> {
        let client = &self.worker.client;
        let lease_over = async {
            match client.workflow_lease_end() {
                Some(end) => tokio::time::sleep_until(end).await,
                None => std::future::pending().await,
            }
        };
        let renewed = tokio::select! {
            biased;
            () = self.worker.local_worker_stopped() => {
                return Err(Error::WorkerLoop("the worker stops".into()));
            }
            renewed = client.heartbeat_workflow_task(self.task, None) => renewed?,
            () = lease_over => return Err(Error::Timeout),
        };
        if self.listens && renewed.cancellation_request.is_some() {
            if let Ok(mut request) = self.request.lock() {
                *request = renewed.cancellation_request;
            }
        }
        Ok(())
    }

    /// Whether the claim still counts, by the Server's word. Without an answer
    /// it asks again until the lease is over.
    async fn is_active(&self) -> bool {
        let client = &self.worker.client;
        let (mut tries, mut late) = (0, false);
        loop {
            match self.renew().await {
                Ok(()) if !client.workflow_lease_is_over() => return true,
                // The worker stood still after the answer, and another one may
                // have the task by now.
                Ok(()) if late => return false,
                Ok(()) => late = true,
                Err(error) => {
                    if !client
                        .try_workflow_task_again(&error, "heartbeat", &mut tries)
                        .await
                    {
                        return false;
                    }
                }
            }
        }
    }

    /// Renews the claim while a local activity runs. Without an answer the
    /// claim counts until the lease is over: nobody else gets the task before.
    async fn is_held(&self) -> bool {
        let client = &self.worker.client;
        match self.renew().await {
            Ok(()) => true,
            Err(error) => client.outlasts(&error) && client.workflow_lease_end().is_some(),
        }
    }

    fn cancellation_requested(&self) -> bool {
        self.request.lock().is_ok_and(|request| request.is_some())
    }

    /// Whether the cancellation reaches this activity.
    fn cancels(&self, activity: &Request) -> bool {
        !activity.shielded && self.cancellation_requested()
    }

    /// Ends the turn with its first `kept` commands. The next workflow task
    /// brings the cancellation, and the workflow goes on from there. Going on now
    /// could lose an outcome: under a cancellation request the Server refuses
    /// most new steps, together with everything reported beside them.
    ///
    /// `read` is how far the workflow had read its message streams by then. A
    /// message that it read later doesn't count as read.
    fn end_turn(
        &self,
        context: &WorkflowContext,
        kept: usize,
        read: StreamPositions,
    ) -> Result<WorkflowTurn> {
        let mut commands = context.take_commands()?;
        commands.truncate(kept);
        drop_refused_group(&mut commands);
        if commands.is_empty() {
            let request = self
                .request
                .lock()
                .map_err(|_| Error::WorkflowStatePoisoned)?
                .take();
            return Ok(request.map_or(WorkflowTurn::ClaimLost, WorkflowTurn::CancellationRequested));
        }
        let (message_stream_cursors, message_stream_waits) = read;
        Ok(WorkflowTurn::Decided(WorkflowTaskDecision {
            message_stream_cursors,
            message_stream_waits,
            ..WorkflowTaskDecision::without_message_streams(commands)
        }))
    }
}

/// Under a cancellation request the Server records everything up to the last
/// outcome of a local activity. It takes no member of a group after that.
pub(super) fn drop_refused_group(commands: &mut Vec<Value>) {
    let recorded = commands
        .iter()
        .rposition(|command| command["type"] == "record_local_activity")
        .map_or(0, |last| last + 1);
    if let Some(group) = commands[recorded..]
        .iter()
        .position(|command| command.get("parallel_group_path").is_some())
    {
        commands.truncate(recorded + group);
    }
}

impl Worker {
    /// Runs the workflow until it waits, with the local activities that it calls.
    pub(super) async fn execute_workflow_turn(
        &self,
        task: WorkflowTask,
        observation: Option<&CancellationRequest>,
        failure_details_limit: Option<usize>,
    ) -> Result<WorkflowTurn> {
        let (task, context, mut future) = match self
            .prepare_workflow_task_execution(task, observation)?
        {
            PreparedWorkflowTask::Decision(decision) => return Ok(WorkflowTurn::Decided(decision)),
            PreparedWorkflowTask::Execution {
                task,
                context,
                future,
            } => (task, context, future),
        };
        let listens = observation.is_none()
            && context
                .state
                .lock()
                .map_err(|_| Error::WorkflowStatePoisoned)?
                .cancellation_history
                .request
                .is_none();
        let claim = LocalClaim {
            worker: self,
            task: &task,
            listens,
            request: Mutex::new(None),
        };
        let mut ran = None;
        let turn = AssertUnwindSafe(self.run_workflow_turn(
            &claim,
            &context,
            &mut future,
            failure_details_limit,
            &mut ran,
        ))
        .catch_unwind()
        .await;
        if let Some((kept, read)) = ran.filter(|_| !matches!(turn, Ok(Ok(_)))) {
            // The task fails. What ran before that is recorded first, or each
            // new try would run it again. The next task comes to the same fault.
            if let Ok(turn @ WorkflowTurn::Decided(_)) = claim.end_turn(&context, kept, read) {
                return Ok(turn);
            }
        }
        turn.unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    }

    /// `ran` tells how many commands there are up to the last local activity
    /// that ran, and how far the streams were read there.
    async fn run_workflow_turn(
        &self,
        claim: &LocalClaim<'_>,
        context: &WorkflowContext,
        future: &mut WorkflowFuture,
        failure_details_limit: Option<usize>,
        ran: &mut Option<(usize, StreamPositions)>,
    ) -> Result<WorkflowTurn> {
        let task = claim.task;
        let mut ended = None;
        loop {
            let outcome = match ended.take() {
                Some(ended) => ended,
                None => Self::poll_workflow_future(context, future)?,
            };
            // Do not run local work for a task that already must fail.
            if let Some(error) = context.take_payload_binding_fault()? {
                return Err(error);
            }
            let requests = {
                let mut state = context
                    .state
                    .lock()
                    .map_err(|_| Error::WorkflowStatePoisoned)?;
                std::mem::take(&mut state.local_activity_requests)
            };
            if requests.is_empty() {
                #[cfg_attr(not(feature = "telemetry"), allow(unused_mut))]
                let mut decision = self.finish_workflow_task_execution(task, context, outcome)?;
                #[cfg(feature = "telemetry")]
                self.stamp_observability_commands(&mut decision.commands);
                return Ok(WorkflowTurn::Decided(decision));
            }
            // The workflow ended without waiting for these. They still run, and
            // it ends with their results in history.
            if !outcome.is_pending() {
                ended = Some(outcome);
            }
            for request in requests {
                let contested = context
                    .state
                    .lock()
                    .map_err(|_| Error::WorkflowStatePoisoned)?
                    .ends_to_record(request.command_index);
                if let Some(prefix) = contested {
                    return Ok(WorkflowTurn::Record(prefix));
                }
                let ended = self
                    .execute_local_activity(claim, context, &request, failure_details_limit)
                    .await?;
                let (wire, result) = match ended {
                    LocalOutcome::Ended(ended) => *ended,
                    // Do not fail, complete, or continue the workflow after a
                    // refused or uncertain lease. Reclaim owns subsequent work.
                    LocalOutcome::ClaimLost => return Ok(WorkflowTurn::ClaimLost),
                    LocalOutcome::Cancelled => {
                        return claim.end_turn(context, request.command_index, request.read)
                    }
                };
                {
                    let mut state = context
                        .state
                        .lock()
                        .map_err(|_| Error::WorkflowStatePoisoned)?;
                    state.commands[request.command_index] = wire;
                    *request
                        .result
                        .lock()
                        .map_err(|_| Error::WorkflowStatePoisoned)? = Some(result);
                }
                let kept = request.command_index + 1;
                *ran = Some((kept, request.read.clone()));
                if claim.cancellation_requested() {
                    return claim.end_turn(context, kept, request.read);
                }
            }
        }
    }

    /// Runs `core` for one workflow task inside the telemetry span and the
    /// interceptors.
    pub(super) async fn observe_workflow_task(
        &self,
        task: &WorkflowTask,
        core: impl Future<Output = Result<Option<WorkflowTaskDecision>>> + Send,
    ) -> (Result<Option<WorkflowTaskDecision>>, CoreProgress) {
        let context = self.workflow_task_interceptor_context(task);
        let mut progress = CoreProgress::NotStarted;
        let core = async {
            let (result, reached) = self.intercept_workflow_task(context, core).await;
            progress = reached;
            result
        };
        #[cfg(feature = "telemetry")]
        if let Some(telemetry) = &self.telemetry {
            let result = telemetry
                .run_observed(
                    "durable.workflow.task",
                    self.workflow_telemetry_fields(task),
                    false,
                    self.workflow_observations(task),
                    core,
                )
                .await;
            return (result, progress);
        }
        let result = core.await;
        (result, progress)
    }

    #[cfg(test)]
    pub(super) async fn execute_workflow_with_local_activities(
        &self,
        task: WorkflowTask,
        failure_details_limit: Option<usize>,
    ) -> Result<Option<WorkflowTaskDecision>> {
        let core = async {
            match self
                .execute_workflow_turn(task.clone(), None, failure_details_limit)
                .await?
            {
                WorkflowTurn::Decided(decision) => Ok(Some(decision)),
                WorkflowTurn::ClaimLost => Ok(None),
                WorkflowTurn::CancellationRequested(_) | WorkflowTurn::Record(_) => {
                    panic!("the workflow has to run again")
                }
            }
        };
        self.observe_workflow_task(&task, core).await.0
    }

    /// Ends when a running local activity has to end with its worker.
    async fn local_worker_stopped(&self) {
        match &self.client.worker_storage_admission {
            Some(admission) => admission.wait_until_work_is_over().await,
            None => std::future::pending::<()>().await,
        }
    }

    async fn externalize_local_command(
        &self,
        task: &WorkflowTask,
        context: &WorkflowContext,
        index: usize,
        wire: &mut Value,
        messages: &[(usize, crate::failure_reporting::LocalText)],
    ) -> Result<()> {
        let mut commands = context
            .state
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?
            .commands
            .clone();
        commands[index] = wire.clone();
        let mut body = json!({"lease_owner": task.lease_owner, "workflow_task_attempt": task.workflow_task_attempt,
            "commands": commands});
        let path = format!("/worker/workflow-tasks/{}/complete", task.task_id);
        let limit = self
            .client
            .known_failure_request_limit(RequestProtocol::DefaultWorker)?;
        crate::failure_reporting::fit_local(&mut body, index, messages, limit)?;
        self.client
            .externalize_runtime_payloads(&mut body, &path, RequestProtocol::DefaultWorker)
            .await?;
        let limit = self
            .client
            .known_failure_request_limit(RequestProtocol::DefaultWorker)?;
        crate::failure_reporting::fit_local(&mut body, index, messages, limit)?;
        *wire = body["commands"][index].take();
        Ok(())
    }

    async fn admit_local_command(
        &self,
        task: &WorkflowTask,
        context: &WorkflowContext,
        index: usize,
        wire: &mut Value,
        messages: &[(usize, crate::failure_reporting::LocalText)],
    ) -> Result<bool> {
        let mut tries = 0;
        loop {
            let error = match self
                .externalize_local_command(task, context, index, wire, messages)
                .await
            {
                Ok(()) => return Ok(true),
                Err(error @ Error::FailureReporting(_)) => return Err(error),
                Err(error) => error,
            };
            if !self
                .client
                .try_workflow_task_again(&error, "external payload", &mut tries)
                .await
            {
                return Ok(false);
            }
        }
    }

    async fn execute_local_activity(
        &self,
        claim: &LocalClaim<'_>,
        context: &WorkflowContext,
        request: &Request,
        failure_details_limit: Option<usize>,
    ) -> Result<LocalOutcome> {
        let task = claim.task;
        let mut wire = context
            .state
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?
            .commands[request.command_index]
            .clone();
        // Serialize and admit input before the callback can produce side effects.
        if !self
            .admit_local_command(task, context, request.command_index, &mut wire, &[])
            .await?
        {
            return Ok(LocalOutcome::ClaimLost);
        }
        let activity_type = wire["activity_type"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        let policy = request.options.retry_policy.as_ref();
        let max_attempts = policy
            .and_then(|policy| policy["max_attempts"].as_u64())
            .unwrap_or(1);
        let started = Instant::now();
        let total_deadline = request
            .options
            .schedule_to_close_timeout
            .map(|seconds| started + Duration::from_secs(seconds));
        let mut attempts = Vec::new();
        let mut messages = Vec::new();
        let (mut heartbeat_count, mut heartbeat_room) = (0, MAX_HEARTBEAT_BYTES);
        for number in 1..=max_attempts {
            if !claim.is_active().await {
                return Ok(LocalOutcome::ClaimLost);
            }
            if claim.cancels(request) {
                return Ok(LocalOutcome::Cancelled);
            }
            let attempt_started = Instant::now();
            let reports = Arc::new(Mutex::new(Heartbeats {
                active: true,
                started: attempt_started,
                last: attempt_started,
                reports: Vec::new(),
                capacity: MAX_HEARTBEATS - heartbeat_count,
                room: heartbeat_room,
                overflowed: false,
                cancelled: false,
            }));
            let close = CloseAttempt(reports.clone());
            let attempt_id = format!(
                "{:x}",
                Sha256::digest(
                    format!(
                        "{}\0{}\0{}\0{}",
                        task.task_id, task.workflow_task_attempt, request.command_index, number
                    )
                    .as_bytes()
                )
            );
            let ctx = ActivityContext {
                client: self.client.clone(),
                task_id: task.task_id.clone(),
                activity_attempt_id: attempt_id.clone(),
                lease_owner: task.lease_owner.clone().unwrap_or_default(),
                activity_type: activity_type.clone(),
                attempt_number: number,
                retry_info: crate::ActivityRetryInfo::new(number, None),
                heartbeat_resume: Default::default(),
                activity_execution_id: None,
                workflow_id: task.workflow_id.clone(),
                run_id: task.run_id.clone(),
                task_queue: self.task_queue.clone(),
                worker_id: self.worker_id.clone(),
                local_heartbeats: Some(reports.clone()),
                worker_session: None,
            };
            let callback = self
                .activities
                .get(&activity_type)
                .filter(|_| total_deadline.is_none_or(|deadline| Instant::now() < deadline));
            let mut future: ActivityFuture = match callback {
                Some(callback) => {
                    self.activity_callback(callback, ctx, request.arguments.clone(), true)
                }
                None if total_deadline.is_some_and(|deadline| Instant::now() >= deadline) => {
                    Box::pin(std::future::pending())
                }
                None => {
                    let unknown = activity_type.clone();
                    Box::pin(async move { Err(Error::ActivityNotRegistered(unknown)) })
                }
            };
            let attempt_deadline = request
                .options
                .start_to_close_timeout
                .map(|seconds| attempt_started + Duration::from_secs(seconds));
            let outcome = loop {
                let heartbeat_deadline = request
                    .options
                    .heartbeat_timeout
                    .map(|seconds| {
                        reports
                            .lock()
                            .map(|reports| reports.last + Duration::from_secs(seconds))
                    })
                    .transpose()
                    .map_err(|_| Error::WorkflowStatePoisoned)?;
                let next_timeout = [
                    (total_deadline, "schedule_to_close"),
                    (attempt_deadline, "start_to_close"),
                    (heartbeat_deadline, "heartbeat"),
                ]
                .into_iter()
                .filter_map(|(deadline, kind)| deadline.map(|d| (d, kind)))
                .min_by_key(|(deadline, _)| *deadline);
                let timeout_kind = next_timeout
                    .map(|(_, kind)| kind)
                    .unwrap_or("start_to_close");
                let timeout = async {
                    match next_timeout {
                        Some((deadline, _)) => tokio::time::sleep_until(deadline.into()).await,
                        None => std::future::pending::<()>().await,
                    }
                };
                tokio::pin!(timeout);
                tokio::select! {
                    biased;
                    _ = self.local_worker_stopped() => return Ok(LocalOutcome::ClaimLost),
                    _ = &mut timeout => {
                        if timeout_kind == "heartbeat" && heartbeat_extended(&reports, request.options.heartbeat_timeout)? { continue; }
                        break Err(LocalAttemptFailure::timeout(timeout_kind));
                    },
                    result = &mut future => {
                        if matches!(result, Err(Error::ActivityExecutionAbandoned(_))) && claim.cancels(request) {
                            return Ok(LocalOutcome::Cancelled);
                        }
                        break result.map_err(|error| local_error(error, failure_details_limit));
                    }
                    held = async {
                        tokio::time::sleep(LEASE_RENEWAL_INTERVAL).await;
                        claim.is_held().await
                    } => {
                        if !held {
                            return Ok(LocalOutcome::ClaimLost);
                        }
                        if claim.cancels(request) {
                            if self.drop_cancelled_activities {
                                return Ok(LocalOutcome::Cancelled);
                            }
                            reports.lock().map_err(|_| Error::WorkflowStatePoisoned)?.cancelled = true;
                        }
                    }
                }
            };
            drop(future);
            drop(close);
            let (heartbeats, overflowed) = {
                let mut reports = reports.lock().map_err(|_| Error::WorkflowStatePoisoned)?;
                heartbeat_room = reports.room;
                (std::mem::take(&mut reports.reports), reports.overflowed)
            };
            heartbeat_count += heartbeats.len();
            let outcome = if overflowed {
                Err(LocalAttemptFailure::application(
                    ActivityError::new(
                        "LocalActivityHeartbeatLimit",
                        "local activity exceeded 1000 heartbeat reports",
                    )
                    .non_retryable(true),
                ))
            } else {
                outcome
            };
            let mut report = json!({"attempt_number": number, "attempt_id": attempt_id,
                "duration_ms": millis(attempt_started.elapsed()), "heartbeats": heartbeats});
            let (result, failure) = match outcome {
                Ok(result) => match encode_typed_envelope(&result, &task.payload_codec) {
                    Ok(envelope) => {
                        wire["result"] = envelope;
                        (Some(result), None)
                    }
                    Err(error) => (
                        None,
                        Some(LocalAttemptFailure::application(
                            ActivityError::new("LocalActivityResultCodecError", error.to_string())
                                .non_retryable(true),
                        )),
                    ),
                },
                Err(failure) => (None, Some(failure)),
            };
            if let Some(failure) = failure {
                let LocalAttemptFailure {
                    metadata,
                    timeout_kind,
                    details,
                } = failure;
                let ActivityError {
                    message,
                    exception_type,
                    mut non_retryable,
                } = metadata;
                non_retryable |= policy
                    .and_then(|policy| policy["non_retryable_error_types"].as_array())
                    .is_some_and(|types| {
                        types
                            .iter()
                            .any(|t| t.as_str() == Some(exception_type.as_str()))
                    });
                let status = if timeout_kind.is_some() {
                    "timed_out"
                } else {
                    "failed"
                };
                report["outcome"] = json!(status);
                let original = crate::failure_reporting::LocalText::new(&message);
                report["message"] = json!(original.render(crate::failure_reporting::MESSAGE_BYTES));
                messages.push((attempts.len(), original));
                report["exception_type"] = json!(exception_type);
                report["non_retryable"] = json!(non_retryable);
                if let Some(kind) = timeout_kind {
                    report["timeout_kind"] = json!(kind);
                }
                let retry = number < max_attempts
                    && !non_retryable
                    && timeout_kind != Some("schedule_to_close");
                if retry {
                    let backoff = policy.map_or(0, |policy| wait_after(policy, number));
                    report["retry_reason"] = json!(if timeout_kind.is_some() {
                        "timeout"
                    } else {
                        "failure"
                    });
                    report["backoff_seconds"] = json!(backoff);
                    attempts.push(report);
                    let wake = Instant::now() + Duration::from_secs(backoff);
                    while Instant::now() < wake {
                        // An elapsed total deadline is reported as the next
                        // terminal attempt, with no further callback invocation.
                        if total_deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                            break;
                        }
                        if !claim.is_active().await {
                            return Ok(LocalOutcome::ClaimLost);
                        }
                        if claim.cancels(request) {
                            return Ok(LocalOutcome::Cancelled);
                        }
                        let deadline = total_deadline.map_or(wake, |d| d.min(wake));
                        tokio::time::sleep(
                            deadline
                                .saturating_duration_since(Instant::now())
                                .min(LEASE_RENEWAL_INTERVAL),
                        )
                        .await;
                    }
                    continue;
                }
                attempts.push(report);
                for field in [
                    "outcome",
                    "message",
                    "exception_type",
                    "non_retryable",
                    "timeout_kind",
                ] {
                    if let Some(value) = attempts.last().unwrap().get(field) {
                        wire[field] = value.clone();
                    }
                }
                wire["attempts"] = json!(attempts);
                if let Some(details) = details {
                    wire["failure_details"] = details;
                }
                if !self
                    .admit_local_command(task, context, request.command_index, &mut wire, &messages)
                    .await?
                    || !claim.is_active().await
                {
                    return Ok(LocalOutcome::ClaimLost);
                }
                // Match the terminal fields Server persists. Database-generated
                // execution/failure IDs are only available on committed replay.
                let mut payload = wire.clone();
                if let Some(details) = wire.get("failure_details") {
                    payload["exception"] =
                        json!({"details": details, "details_payload_codec": DEFAULT_CODEC});
                }
                payload["attempt_number"] = json!(number);
                payload["failure_category"] = json!(if timeout_kind.is_some() {
                    "timeout"
                } else {
                    "application"
                });
                if timeout_kind.is_some() {
                    payload["exception_class"] = payload["exception_type"].take();
                    payload.as_object_mut().unwrap().remove("exception_type");
                    payload.as_object_mut().unwrap().remove("non_retryable");
                }
                let event = HistoryEvent {
                    event_type: if timeout_kind.is_some() {
                        "ActivityTimedOut"
                    } else {
                        "ActivityFailed"
                    }
                    .into(),
                    payload,
                    raw: HashMap::new(),
                };
                let result =
                    activity_outcome(&event, &task.payload_codec, Some(activity_type.clone()))?;
                return Ok(LocalOutcome::Ended(Box::new((wire, result))));
            }
            report["outcome"] = json!("completed");
            attempts.push(report);
            wire["outcome"] = json!("completed");
            wire["attempts"] = json!(attempts);
            if !self
                .admit_local_command(task, context, request.command_index, &mut wire, &messages)
                .await?
                || !claim.is_active().await
            {
                return Ok(LocalOutcome::ClaimLost);
            }
            return Ok(LocalOutcome::Ended(Box::new((wire, Ok(result.unwrap())))));
        }
        unreachable!("validated local retry budget includes at least one attempt")
    }
}

struct LocalAttemptFailure {
    metadata: ActivityError,
    timeout_kind: Option<&'static str>,
    details: Option<Value>,
}

impl LocalAttemptFailure {
    fn application(metadata: ActivityError) -> Self {
        Self {
            metadata,
            timeout_kind: None,
            details: None,
        }
    }

    fn timeout(kind: &'static str) -> Self {
        Self {
            metadata: ActivityError::new(
                "LocalActivityTimeout",
                format!("local activity exceeded {kind} timeout"),
            ),
            timeout_kind: Some(kind),
            details: None,
        }
    }
}

fn local_error(error: Error, details_limit: Option<usize>) -> LocalAttemptFailure {
    // Workers refuse local activities under payload protection.
    let report = crate::activity_error::ActivityFailureReport::from_error(
        &error,
        "RustActivityError",
        false,
    );
    LocalAttemptFailure {
        metadata: report.metadata,
        timeout_kind: None,
        details: report
            .details
            .zip(details_limit)
            .and_then(|(details, limit)| failure_details_envelope(details, limit)),
    }
}

fn heartbeat_extended(reports: &Arc<Mutex<Heartbeats>>, timeout: Option<u64>) -> Result<bool> {
    let reports = reports.lock().map_err(|_| Error::WorkflowStatePoisoned)?;
    Ok(timeout.is_some_and(|seconds| reports.last + Duration::from_secs(seconds) > Instant::now()))
}

/// The delay before retrying after attempt `number` (1-based). Once attempts
/// outnumber the backoff list, the final entry repeats, as it does for
/// Server-scheduled activities (durable-workflow/.github#219). No list means
/// no delay.
#[cfg(test)]
mod local_retry_backoff_tests {
    use super::{wait_after, LocalActivityOptions};
    use crate::ActivityRetryPolicy;
    use serde_json::json;
    use std::time::Duration;

    #[test]
    fn a_local_activity_without_timeouts_gets_the_default_start_to_close() {
        let validated = LocalActivityOptions::new()
            .into_activity_options()
            .validate()
            .expect("valid default local options");
        assert_eq!(validated.start_to_close_timeout, Some(3600));
        assert_eq!(validated.schedule_to_close_timeout, None);
        assert_eq!(validated.heartbeat_timeout, None);
    }

    #[test]
    fn any_explicit_local_timeout_replaces_the_default() {
        for options in [
            LocalActivityOptions::new().start_to_close_timeout(Duration::from_secs(5)),
            LocalActivityOptions::new().schedule_to_close_timeout(Duration::from_secs(7)),
            LocalActivityOptions::new().heartbeat_timeout(Duration::from_secs(2)),
        ] {
            let explicit = options.clone();
            let validated = options
                .into_activity_options()
                .validate()
                .expect("valid local options");
            assert_eq!(
                validated.start_to_close_timeout,
                explicit
                    .start_to_close_timeout
                    .map(|timeout| timeout.as_secs())
            );
            assert_eq!(
                validated.schedule_to_close_timeout,
                explicit
                    .schedule_to_close_timeout
                    .map(|timeout| timeout.as_secs())
            );
            assert_eq!(
                validated.heartbeat_timeout,
                explicit.heartbeat_timeout.map(|timeout| timeout.as_secs())
            );
        }
    }

    fn local_delays(policy: ActivityRetryPolicy) -> (serde_json::Value, Vec<u64>) {
        let validated = LocalActivityOptions::new()
            .retry_policy(policy)
            .into_activity_options()
            .validate()
            .expect("valid local policy");
        let policy = validated.retry_policy.expect("encoded retry policy");
        let attempts = policy["max_attempts"].as_u64().unwrap();
        let delays = (1..attempts)
            .map(|number| wait_after(&policy, number))
            .collect();
        (policy, delays)
    }

    #[test]
    fn capped_exponential_local_policy_keeps_waiting_the_cap() {
        // Generation stops at the cap; the repeat rule keeps every later
        // local retry at the cap instead of retrying immediately.
        let (policy, delays) = local_delays(ActivityRetryPolicy::new(7).exponential_backoff(
            Duration::from_secs(1),
            2,
            Some(Duration::from_secs(4)),
        ));
        assert_eq!(policy["backoff_seconds"], json!([1, 2, 4]));
        assert_eq!(delays, vec![1, 2, 4, 4, 4, 4]);
    }

    #[test]
    fn explicit_short_and_empty_local_lists_follow_the_documented_rule() {
        let (_, short) = local_delays(
            ActivityRetryPolicy::new(5)
                .backoff_intervals([Duration::from_secs(1), Duration::from_secs(2)]),
        );
        assert_eq!(short, vec![1, 2, 2, 2]);
        let (policy, empty) = local_delays(ActivityRetryPolicy::new(5).backoff_intervals([]));
        assert_eq!(policy["backoff_seconds"], json!([]));
        assert_eq!(empty, vec![0, 0, 0, 0]);
    }

    #[test]
    fn repeats_the_final_entry_once_the_list_runs_out() {
        let policy = json!({"max_attempts": 5, "backoff_seconds": [1, 2]});
        let delays: Vec<u64> = (1..=4).map(|number| wait_after(&policy, number)).collect();
        assert_eq!(delays, vec![1, 2, 2, 2]);
    }

    #[test]
    fn no_list_or_no_policy_means_no_delay() {
        let empty = json!({"max_attempts": 3, "backoff_seconds": []});
        let missing = json!({"max_attempts": 3});
        assert_eq!(wait_after(&empty, 2), 0);
        assert_eq!(wait_after(&missing, 2), 0);
    }
}
