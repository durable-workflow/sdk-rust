//! One run of a workflow in memory: which steps are open, and when they end.
//!
//! The run has a clock of its own. When the workflow waits, the clock jumps to
//! whatever is due next: a timer, a timeout, or a signal or cancellation that
//! the test planned. Everything is recorded as history events in the form that
//! a Server gives them, and each turn replays them from the beginning.

use super::{
    runner::{Attempt, Budget},
    TestingError, WorkflowEnvironment, WorkflowHistory,
};
use crate::cancellation_scope::CancellationScopeOpening;
use crate::{
    json, workflow_failure_command, AvroValue, CancellationDelivery, CancellationRequest, Error,
    HistoryEvent, ParallelGroupMetadata, PreparedWorkflowTask, Result, Value, Worker,
    WorkflowTaskDecision,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    task::Poll,
    time::Duration,
};

/// The time that a run has for its cleanup, as on a Server.
const CLEANUP: Duration = Duration::from_secs(600);

/// After so many failures of an activity without a limit on its attempts, a
/// test fails, unless something else can end the wait.
const KEEPS_FAILING: usize = 100;

/// What a test sends to the run.
#[derive(Clone, Debug)]
pub(super) enum Input {
    Signal { name: String, arguments: Value },
    Cancel { reason: String },
}

/// A step that has begun and not ended.
pub(super) struct Step {
    pub(super) sequence: u64,
    pub(super) command: Value,
    /// The payload of the event that began it.
    pub(super) payload: Value,
    /// When it ends by itself, or is tried again.
    due: Option<Duration>,
    /// The messages of an activity's failed attempts.
    pub(super) failures: Vec<String>,
}

impl Step {
    pub(super) fn kind(&self) -> &str {
        self.command["type"].as_str().unwrap_or_default()
    }

    fn path(&self) -> Vec<ParallelGroupMetadata> {
        self.command
            .get("parallel_group_path")
            .and_then(|path| serde_json::from_value(path.clone()).ok())
            .unwrap_or_default()
    }

    fn is_condition(&self) -> bool {
        self.kind() == "open_condition_wait"
    }
}

/// A command in the words of a message.
fn name(command: &Value) -> String {
    let text = |field: &str| command[field].as_str().unwrap_or_default();
    match command["type"].as_str().unwrap_or_default() {
        "start_timer" => format!("a timer of {} s", command["delay_seconds"]),
        "open_signal_wait" => format!("the signal {:?}", text("signal_name")),
        "open_condition_wait" => format!("the condition {:?}", text("condition_key")),
        "start_child_workflow" => format!("the child workflow {:?}", text("workflow_type")),
        "record_local_activity" => format!("the local activity {:?}", text("activity_type")),
        _ => format!("the activity {:?}", text("activity_type")),
    }
}

/// The members that a race can have on a Server, in either order. A group can
/// only hold child workflows.
const PAIRS: [(&str, &str); 9] = [
    ("activity", "timer"),
    ("child", "signal"),
    ("child", "condition"),
    ("group", "signal"),
    ("group", "condition"),
    ("signal", "signal"),
    ("child", "timer"),
    ("group", "timer"),
    ("timer", "condition"),
];

/// Refuse a new race that a Server refuses, so that a test doesn't pass where
/// the real run stands still.
fn check_races(commands: &[Value]) -> Result<()> {
    type Members = BTreeMap<u64, (&'static str, String)>;
    let mut races: BTreeMap<&str, Members> = BTreeMap::new();
    for command in commands {
        let race = &command["parallel_group_path"][0];
        if race["parallel_group_mode"] != "select" {
            continue;
        }
        let kind = match command["type"].as_str().unwrap_or_default() {
            "schedule_activity" => "activity",
            "start_child_workflow" => "child",
            "start_timer" => "timer",
            "open_signal_wait" => "signal",
            "open_condition_wait" => "condition",
            _ => "other",
        };
        let group = race["selection_member_kind"] == "group";
        let member = match (group, kind) {
            (true, "child") => ("group", format!("a group with {}", name(command))),
            (true, _) => ("other", format!("a group with {}", name(command))),
            _ => (kind, name(command)),
        };
        races
            .entry(race["parallel_group_id"].as_str().unwrap_or_default())
            .or_default()
            .entry(
                race["selection_member_base_sequence"]
                    .as_u64()
                    .unwrap_or_default(),
            )
            .and_modify(|(found, _)| {
                if member.0 == "other" {
                    *found = "other";
                }
            })
            .or_insert(member);
    }
    for members in races.into_values() {
        let kinds: Vec<_> = members.values().map(|(kind, _)| *kind).collect();
        let supported = matches!(kinds[..], [one, two]
            if PAIRS.contains(&(one, two)) || PAIRS.contains(&(two, one)));
        if !supported {
            let names: Vec<_> = members.into_values().map(|(_, name)| name).collect();
            return Err(TestingError::UnsupportedRace(names.join(" and ")).into());
        }
    }
    Ok(())
}

/// A selection that no member has won yet.
struct Selection {
    group: ParallelGroupMetadata,
    /// The members by their first sequence.
    members: BTreeMap<u64, ParallelGroupMetadata>,
    ended: BTreeSet<u64>,
}

impl Selection {
    fn contains(&self, sequence: u64) -> bool {
        let base = self.group.parallel_group_base_sequence;
        (base..base + self.group.parallel_group_size as u64).contains(&sequence)
    }
}

/// What the workflow's code did in one turn.
struct Turn {
    commands: Vec<Value>,
    opening: Option<CancellationScopeOpening>,
    delivery: Option<CancellationDelivery>,
    result: Option<Result<AvroValue>>,
}

/// How a run ended.
pub(super) enum End {
    Returned(Result<AvroValue>),
    /// The command, and what had not arrived yet with its time from now.
    ContinuedAsNew(Value, Vec<(Duration, Input)>),
}

struct Cancellation {
    request: CancellationRequest,
    ends: Duration,
    delivered: bool,
}

pub(super) struct Run<'a> {
    pub(super) env: &'a WorkflowEnvironment,
    pub(super) history: WorkflowHistory,
    worker: Worker,
    started: jiff::Timestamp,
    now: Duration,
    sequence: u64,
    open: BTreeMap<u64, Step>,
    selections: Vec<Selection>,
    inputs: Vec<(Duration, Input)>,
    cancellation: Option<Cancellation>,
    /// The parent of each scope that a cancellation of the run reaches.
    reached_scopes: BTreeMap<String, String>,
    pub(super) sent_signals: Vec<super::SentSignal>,
}

impl<'a> Run<'a> {
    pub(super) fn new(
        env: &'a WorkflowEnvironment,
        name: &str,
        arguments: Value,
        run_id: &str,
        started: jiff::Timestamp,
        inputs: Vec<(Duration, Input)>,
    ) -> Result<Self> {
        let mut history = WorkflowHistory::from_history(name, (), json!([]))?
            .task_queue(env.worker.task_queue.clone());
        history.task.arguments = Some(arguments.clone());
        history.task.workflow_id = Some("offline-workflow".into());
        history.task.run_id = Some(run_id.into());
        history.task.task_id = "offline-task".into();
        history.task.workflow_task_attempt = 1;
        history.task.lease_owner = Some(env.worker.worker_id.clone());
        history = history.replay_clock(json!({
            "schema": "durable-workflow.worker-replay-clock/v1", "workflow_run_id": run_id,
            "started_at": timestamp(started), "source": "run_started_at",
        }))?;
        let mut worker = env.worker.clone();
        worker.task_times.run_started_at = history.replay_entry();
        let mut run = Self {
            env,
            history,
            worker,
            started,
            now: Duration::ZERO,
            sequence: 0,
            open: BTreeMap::new(),
            selections: Vec::new(),
            inputs,
            cancellation: None,
            reached_scopes: BTreeMap::new(),
            sent_signals: Vec::new(),
        };
        run.inputs.sort_by_key(|(at, _)| *at);
        run.append(
            "WorkflowStarted",
            json!({
                "workflow_type": name, "arguments": arguments,
                "task_queue": run.env.worker.task_queue, "workflow_run_id": run_id,
            }),
        )?;
        Ok(run)
    }

    pub(super) fn time(&self) -> jiff::Timestamp {
        self.started + self.now
    }

    fn run_id(&self) -> &str {
        self.history.task.run_id.as_deref().unwrap_or_default()
    }

    /// Record an event and return its ID.
    pub(super) fn append(&mut self, kind: &str, payload: Value) -> Result<String> {
        let number = self.history.task.history_events.len() + 1;
        let id = format!("{}-event-{number}", self.run_id());
        let time = timestamp(self.time());
        let event: HistoryEvent = serde_json::from_value(json!({
            "id": id, "sequence": number, "namespace": self.worker.client.namespace,
            "event_type": kind, "timestamp": time, "recorded_at": time, "payload": payload,
        }))?;
        self.history.task.history_events.push(event);
        Ok(id)
    }

    pub(super) async fn drive(&mut self, budget: &mut Budget) -> Result<End> {
        self.deliver_due()?;
        loop {
            budget.spend()?;
            let turn = self.turn()?;
            check_races(&turn.commands)?;
            let mut waits = true;
            for command in turn.commands {
                budget.spend()?;
                match command["type"].as_str().unwrap_or_default() {
                    "complete_workflow" => {
                        self.append("WorkflowCompleted", json!({"output": command["result"]}))?;
                    }
                    "continue_as_new" => {
                        self.sequence += 1;
                        let mut payload = event_payload(&command);
                        payload["sequence"] = json!(self.sequence);
                        self.append("WorkflowContinuedAsNew", payload)?;
                        let now = self.now;
                        let left = std::mem::take(&mut self.inputs)
                            .into_iter()
                            .map(|(at, input)| (at.saturating_sub(now), input))
                            .collect();
                        return Ok(End::ContinuedAsNew(command, left));
                    }
                    "resolve_condition_wait" => {
                        let resolved_at = json!({"resolved_at": timestamp(self.time())});
                        let sequence = command["sequence"].as_u64().unwrap_or_default();
                        self.end(sequence, "ConditionWaitSatisfied", resolved_at)?;
                    }
                    _ => waits &= self.begin(command)?,
                }
            }
            if let Some(result) = turn.result {
                if let Err(error) = &result {
                    let mut payload = json!({"message": error.to_string()});
                    let cancelled = self.cancellation.as_ref().is_some_and(|it| it.delivered);
                    if cancelled {
                        payload["closed_reason"] = json!(if error.is_cancellation() {
                            "cancelled"
                        } else {
                            "cleanup_failed"
                        });
                    }
                    let kind = if cancelled {
                        "WorkflowCancelled"
                    } else {
                        "WorkflowFailed"
                    };
                    self.append(kind, payload)?;
                }
                return Ok(End::Returned(result));
            }
            if let Some(opening) = turn.opening {
                self.open_scope(&opening)?;
            } else if let Some(delivery) = turn.delivery {
                self.deliver_cancellation(&delivery)?;
            } else if waits && !self.go_on(budget).await? {
                return Err(TestingError::Waiting(self.waiting_for()).into());
            }
        }
    }

    /// Replay the history and run the workflow's code until it waits.
    fn turn(&mut self) -> Result<Turn> {
        self.worker.task_times.started_at = Some(self.time());
        let observation = self.cancellation.as_ref().map(|it| &it.request);
        let prepared = self
            .worker
            .prepare_workflow_task_execution(self.history.task.clone(), observation)?;
        let PreparedWorkflowTask::Execution {
            task,
            context,
            mut future,
        } = prepared
        else {
            return Err(TestingError::UnsupportedCommand("workflow update".into()).into());
        };
        let outcome = Worker::poll_workflow_future(&context, &mut future)?;
        // The live supervisor resolves local calls under its lease. Here they
        // are recorded like other steps, and the next turn reads the outcome.
        let suspended = {
            let mut state = context
                .state
                .lock()
                .map_err(|_| Error::WorkflowStatePoisoned)?;
            state.local_activity_requests.clear();
            state.cancellation_delivery_pending() || state.cancellation_scope_opening.is_some()
        };
        if let Some(error) = context.take_payload_binding_fault()? {
            return Err(error);
        }
        let result = match outcome {
            Poll::Ready(Err(error)) if !suspended && !matches!(error, Error::ContinueAsNew(_)) => {
                if crate::workflow_task_integrity_error(&error) {
                    return Err(error);
                }
                context.ensure_history_consumed()?;
                return Ok(Turn {
                    commands: context.take_commands()?,
                    opening: None,
                    delivery: None,
                    result: Some(Err(error)),
                });
            }
            Poll::Ready(Ok(ref value)) if !suspended => Some(Ok(value.clone())),
            _ => None,
        };
        let WorkflowTaskDecision {
            commands,
            cancellation_delivery,
            cancellation_scope_opening,
            cancellation_scope_delivery,
            ..
        } = self
            .worker
            .finish_workflow_task_execution(&task, &context, outcome)?;
        if cancellation_scope_delivery.is_some() {
            return Err(TestingError::ScopeCancellation.into());
        }
        Ok(Turn {
            commands,
            opening: cancellation_scope_opening,
            delivery: cancellation_delivery,
            result,
        })
    }

    /// Record a command. False if the workflow does not wait for it.
    fn begin(&mut self, command: Value) -> Result<bool> {
        let kind = command["type"].as_str().unwrap_or_default().to_owned();
        let mut payload = event_payload(&command);
        if kind == "cancel_selection_operation" {
            let base = command["member_base_sequence"].as_u64().unwrap_or_default();
            let size = command["member_size"].as_u64().unwrap_or_default();
            self.open
                .retain(|sequence, _| !(base..base + size).contains(sequence));
            self.append("SelectionOperationCancelled", payload)?;
            return Ok(false);
        }
        self.sequence += 1;
        let sequence = self.sequence;
        payload["sequence"] = json!(sequence);
        let recorded = match kind.as_str() {
            "record_side_effect" => "SideEffectRecorded",
            "record_version_marker" => "VersionMarkerRecorded",
            "upsert_search_attributes" => "SearchAttributesUpserted",
            "upsert_memo" => {
                payload["merged"] = super::runner::merged_memo(&self.history, &payload)?;
                "MemoUpserted"
            }
            "signal_external_workflow" => {
                self.signal_another_workflow(&command, sequence)?;
                return Ok(false);
            }
            crate::cancellation_scope::REQUEST_COMMAND => {
                return Err(TestingError::ScopeCancellation.into());
            }
            _ => {
                self.open_step(&kind, command, payload)?;
                return Ok(true);
            }
        };
        self.append(recorded, payload)?;
        Ok(false)
    }

    fn open_step(&mut self, kind: &str, command: Value, mut payload: Value) -> Result<()> {
        let sequence = self.sequence;
        let after = |field: &str| command[field].as_u64().map(Duration::from_secs);
        let mut due = Some(self.now);
        let event = match kind {
            "start_timer" => {
                payload["timer_id"] = json!(format!("offline-timer-{sequence}"));
                due = after("delay_seconds").map(|delay| self.now + delay);
                "TimerScheduled"
            }
            "open_condition_wait" => {
                payload["condition_wait_id"] = json!(format!("offline-condition-{sequence}"));
                due = after("timeout_seconds").map(|timeout| self.now + timeout);
                "ConditionWaitOpened"
            }
            "open_signal_wait" => {
                payload["signal_wait_id"] = json!(format!("offline-signal-wait-{sequence}"));
                due = None;
                "SignalWaitOpened"
            }
            "start_child_workflow" => {
                let child = payload.as_object_mut().expect("command object");
                let name = child.remove("workflow_type").unwrap_or_default();
                let id = child.remove("workflow_id");
                child.insert("child_workflow_type".into(), name);
                child.insert(
                    "child_call_id".into(),
                    json!(format!("offline-child-call-{sequence}")),
                );
                child.insert(
                    "child_workflow_instance_id".into(),
                    id.clone()
                        .unwrap_or_else(|| json!(format!("offline-child-{sequence}"))),
                );
                if let Some(id) = id {
                    child.insert("requested_child_id".into(), id);
                }
                child.insert(
                    "child_workflow_run_id".into(),
                    json!(format!("offline-child-run-{sequence}")),
                );
                "ChildWorkflowScheduled"
            }
            "schedule_activity" | "record_local_activity" => {
                self.env
                    .describe_activity(&command, &mut payload, sequence)?;
                "ActivityScheduled"
            }
            _ => return Err(TestingError::UnsupportedCommand(kind.into()).into()),
        };
        self.append(event, payload.clone())?;
        let step = Step {
            sequence,
            command,
            payload,
            due,
            failures: Vec::new(),
        };
        self.time_limit("TimerScheduled", &step)?;
        if let Some(group) = step
            .path()
            .first()
            .filter(|group| group.parallel_group_mode.as_deref() == Some("select"))
        {
            let base = group.selection_member_base_sequence.unwrap_or(sequence);
            if !self
                .selections
                .iter()
                .any(|selection| selection.group.parallel_group_id == group.parallel_group_id)
            {
                self.selections.push(Selection {
                    group: group.clone(),
                    members: BTreeMap::new(),
                    ended: BTreeSet::new(),
                });
            }
            let selection = self
                .selections
                .iter_mut()
                .find(|selection| selection.group.parallel_group_id == group.parallel_group_id)
                .expect("the selection was added");
            selection.members.insert(base, group.clone());
        }
        self.open.insert(sequence, step);
        Ok(())
    }

    /// Record the timer of a condition's timeout.
    fn time_limit(&mut self, event: &str, step: &Step) -> Result<()> {
        if !step.is_condition() || step.command["timeout_seconds"].is_null() {
            return Ok(());
        }
        let mut payload = step.payload.clone();
        payload["timer_kind"] = json!("condition_timeout");
        payload["timer_id"] = json!(format!("offline-timer-{}", step.sequence));
        payload["delay_seconds"] = step.command["timeout_seconds"].clone();
        self.append(event, payload)?;
        Ok(())
    }

    fn signal_another_workflow(&mut self, command: &Value, sequence: u64) -> Result<()> {
        let workflow_id = command["workflow_id"].as_str().unwrap_or_default();
        let signal = super::SentSignal {
            workflow_id: workflow_id.into(),
            run_id: command["run_id"].as_str().map(str::to_owned),
            signal_name: command["signal_name"].as_str().unwrap_or_default().into(),
            arguments: crate::decode_task_avro_arguments(
                command.get("arguments"),
                crate::DEFAULT_CODEC,
            )?
            .into_json()?,
        };
        let outcome = self
            .env
            .external_outcomes
            .get(workflow_id)
            .copied()
            .unwrap_or(crate::ExternalSignalOutcome::Delivered);
        let mut payload = json!({
            "sequence": sequence, "target_workflow_instance_id": workflow_id,
            "target_workflow_run_id": command["run_id"], "signal_name": command["signal_name"],
            "request_id": format!("workflow-signal:{}:{sequence}", self.run_id()),
        });
        let mut request = payload.clone();
        request["arguments"] = command["arguments"].clone();
        request["payload_codec"] = json!(crate::DEFAULT_CODEC);
        self.append("ExternalSignalRequested", request)?;
        payload["outcome"] = json!(outcome.as_str());
        let event = if outcome == crate::ExternalSignalOutcome::Delivered {
            "ExternalSignalDelivered"
        } else {
            payload["reason"] = json!(outcome.as_str());
            "ExternalSignalFailed"
        };
        self.append(event, payload)?;
        self.sent_signals.push(signal);
        Ok(())
    }

    fn open_scope(&mut self, opening: &CancellationScopeOpening) -> Result<()> {
        self.sequence += 1;
        let scope = format!("offline-scope-{}", self.sequence);
        if !opening.shield_parent {
            self.reached_scopes
                .insert(scope.clone(), opening.parent_scope_id.clone());
        }
        let payload = json!({
            "schema": "durable-workflow.cancellation-scope/v1", "workflow_run_id": self.run_id(),
            "sequence": self.sequence, "scope_id": scope,
            "parent_scope_id": opening.parent_scope_id, "shield_parent": opening.shield_parent,
        });
        self.append("CancellationScopeOpened", payload)?;
        Ok(())
    }

    // -- What ends while the workflow waits --------------------------------

    /// End what is due next, until the workflow can go on. False if nothing
    /// ever ends by itself.
    async fn go_on(&mut self, budget: &mut Budget) -> Result<bool> {
        self.refuse_cancelled_scope()?;
        let mut changed = false;
        loop {
            let next = self
                .open
                .values()
                .filter_map(|step| step.due.map(|due| (due, step.sequence)))
                .min();
            if changed && next.is_none_or(|(due, _)| due > self.now) {
                return Ok(true);
            }
            if let Some((at, _)) = self.inputs.first() {
                if next.is_none_or(|(due, _)| *at <= due) {
                    self.now = self.now.max(*at);
                    self.deliver_due()?;
                    return Ok(true);
                }
            }
            let Some((due, sequence)) = next else {
                return Ok(false);
            };
            if self.cancellation.as_ref().is_some_and(|it| due > it.ends) {
                return Err(TestingError::CleanupTimedOut(self.waiting_for()).into());
            }
            budget.spend()?;
            self.now = self.now.max(due);
            let selections = self.selections.len();
            changed |= self.finish(sequence, budget).await?;
            if self.selections.len() < selections {
                // The other members go on after the workflow has seen the
                // winner, which can cancel them.
                return Ok(true);
            }
        }
    }

    /// End a step that is due. False if its mock never finishes.
    async fn finish(&mut self, sequence: u64, budget: &mut Budget) -> Result<bool> {
        let step = &self.open[&sequence];
        let (event, payload) = match step.kind() {
            "start_timer" => ("TimerFired", json!({})),
            "open_condition_wait" => {
                let step = self.open.remove(&sequence).expect("open step");
                self.time_limit("TimerFired", &step)?;
                self.open.insert(sequence, step);
                ("ConditionWaitTimedOut", json!({}))
            }
            "start_child_workflow" => match self.env.run_child(step, budget).await? {
                Some(ended) => ended,
                None => return self.leave_open(sequence),
            },
            _ => {
                let name = step.command["activity_type"].as_str().unwrap_or_default();
                if self.env.open_activities.contains(name) {
                    return self.leave_open(sequence);
                }
                budget.spend()?;
                match self.env.run_activity_step(step).await? {
                    Attempt::Ended(event, payload) => (event, payload),
                    Attempt::Failed {
                        message,
                        retry,
                        wait,
                    } => {
                        self.append("ActivityRetryScheduled", retry)?;
                        return self.try_again(sequence, message, wait);
                    }
                }
            }
        };
        self.end(sequence, event, payload)?;
        Ok(true)
    }

    /// Plan an activity's next attempt.
    fn try_again(&mut self, sequence: u64, message: String, wait: Duration) -> Result<bool> {
        let endless = |step: &Step| {
            step.payload["activity"]["retry_policy"]["max_attempts"].is_null()
                && !step.failures.is_empty()
        };
        let due = self.now + wait;
        let step = self.open.get_mut(&sequence).expect("open step");
        step.due = Some(due);
        step.failures.push(message.clone());
        let (step, failures) = (&self.open[&sequence], self.open[&sequence].failures.len());
        let alone = self.inputs.is_empty()
            && !self
                .open
                .values()
                .any(|other| other.due.is_some() && !endless(other));
        if failures < KEEPS_FAILING || !endless(step) || !alone {
            return Ok(false);
        }
        if !self.is_pending(sequence) {
            // It lost its race, so the workflow waits for something else.
            return self.leave_open(sequence);
        }
        Err(TestingError::ActivityKeepsFailing {
            activity: step.command["activity_type"]
                .as_str()
                .unwrap_or_default()
                .into(),
            failures,
            message,
        }
        .into())
    }

    fn leave_open(&mut self, sequence: u64) -> Result<bool> {
        if let Some(step) = self.open.get_mut(&sequence) {
            step.due = None;
        }
        Ok(false)
    }

    /// Record the end of a step, and of the selection that it decides.
    fn end(&mut self, sequence: u64, event: &str, result: Value) -> Result<()> {
        let step = self.open.remove(&sequence).expect("open step");
        let mut payload = step.payload.clone();
        if let (Some(payload), Value::Object(result)) = (payload.as_object_mut(), result) {
            payload.extend(result);
        }
        let id = self.append(event, payload)?;
        let failed = matches!(event, "ActivityFailed" | "ChildRunFailed");
        let Some(index) = self
            .selections
            .iter()
            .position(|selection| selection.contains(sequence))
        else {
            return Ok(());
        };
        let selection = &mut self.selections[index];
        selection.ended.insert(sequence);
        let (base, member) = selection
            .members
            .range(..=sequence)
            .next_back()
            .map(|(base, member)| (*base, member.clone()))
            .expect("a member of the selection");
        let size = member.selection_member_size.unwrap_or(1) as u64;
        if !failed && !(base..base + size).all(|it| selection.ended.contains(&it)) {
            return Ok(());
        }
        let selection = self.selections.remove(index);
        let kind = member.selection_member_kind.clone().unwrap_or_default();
        let identity = match kind.as_str() {
            "group" => json!(format!("group:{base}:{size}")),
            "activity" => step.payload["activity_execution_id"].clone(),
            "child" => step.payload["child_workflow_run_id"].clone(),
            "timer" => step.payload["timer_id"].clone(),
            "signal" => step.payload["signal_wait_id"].clone(),
            _ => step.payload["condition_wait_id"].clone(),
        };
        self.append(
            "SelectionResolved",
            json!({
                "selection_group_id": selection.group.parallel_group_id,
                "selection_group_base_sequence": selection.group.parallel_group_base_sequence,
                "selection_group_size": selection.group.parallel_group_size,
                "member_key": member.selection_member_key,
                "member_index": member.selection_member_index,
                "member_base_sequence": base, "member_size": size, "operation_kind": kind,
                "operation_identity": identity,
                "outcome": if failed { "failed" } else { "completed" },
                "resolution_event_id": id, "resolution_event_type": event,
            }),
        )?;
        Ok(())
    }

    /// Whether the step is open, and not a member of a decided selection.
    fn is_pending(&self, sequence: u64) -> bool {
        self.open.get(&sequence).is_some_and(|step| {
            step.path().first().is_none_or(|group| {
                group.parallel_group_mode.as_deref() != Some("select")
                    || self
                        .selections
                        .iter()
                        .any(|selection| selection.contains(sequence))
            })
        })
    }

    // -- Signals and cancellation ------------------------------------------

    fn deliver_due(&mut self) -> Result<()> {
        while self.inputs.first().is_some_and(|(at, _)| *at <= self.now) {
            match self.inputs.remove(0).1 {
                Input::Signal { name, arguments } => self.receive_signal(&name, &arguments)?,
                Input::Cancel { reason } => self.request_cancellation(&reason)?,
            }
        }
        Ok(())
    }

    fn receive_signal(&mut self, name: &str, arguments: &Value) -> Result<()> {
        let number = self.history.task.history_events.len() + 1;
        let mut payload = json!({
            "signal_id": format!("offline-signal-{number}"), "signal_name": name,
            "arguments": arguments, "payload_codec": crate::DEFAULT_CODEC,
        });
        self.append("SignalReceived", payload.clone())?;
        // Only `SignalReceived` has the arguments.
        payload = json!({"signal_id": payload["signal_id"], "signal_name": name});
        let wait = self
            .open
            .values()
            .find(|step| step.kind() == "open_signal_wait" && step.command["signal_name"] == name)
            .map(|step| step.sequence);
        match wait {
            Some(sequence) => self.end(sequence, "SignalApplied", payload),
            None => {
                payload["signal_wait_id"] = json!(format!("signal-command:offline-{number}"));
                self.append("SignalApplied", payload).map(|_| ())
            }
        }
    }

    fn request_cancellation(&mut self, reason: &str) -> Result<()> {
        if self.cancellation.is_some() {
            return Ok(());
        }
        let id = format!("{}-cancellation", self.run_id());
        let requested = timestamp(self.time());
        let deadline = timestamp(self.time() + CLEANUP);
        let mut request = CancellationRequest::new(&id, &requested, &deadline);
        request.history_refresh_page_token = Some("offline-history".into());
        let workflow_id = self.history.task.workflow_id.clone().unwrap_or_default();
        let payload = json!({
            "workflow_command_id": id, "workflow_instance_id": workflow_id,
            "workflow_run_id": self.run_id(), "reason": reason, "cleanup_deadline_at": deadline,
            "cancellation": {
                "schema": "durable-workflow.cancellation-context/v1", "request_id": id,
                "root_request_id": id, "root_workflow_instance_id": workflow_id,
                "root_workflow_run_id": self.run_id(), "parent_request_id": null,
                "reason": reason,
                "requester": {"type": "test", "label": "WorkflowEnvironment"}, "source": "test",
                "requested_at": requested, "cleanup_deadline_at": deadline,
                "lineage": [{"request_id": id, "workflow_instance_id": workflow_id,
                    "workflow_run_id": self.run_id()}],
            },
        });
        self.append("CooperativeCancellationRequested", payload)?;
        self.cancellation = Some(Cancellation {
            request,
            ends: self.now + CLEANUP,
            delivered: false,
        });
        Ok(())
    }

    /// Interrupt the step that the workflow waits for.
    fn deliver_cancellation(&mut self, delivery: &CancellationDelivery) -> Result<()> {
        self.open
            .retain(|sequence, _| !delivery.interrupts(*sequence));
        self.selections
            .retain(|selection| !delivery.interrupts(selection.group.parallel_group_base_sequence));
        self.sequence = self
            .sequence
            .max(delivery.sequence + delivery.sequence_span - 1);
        let mut payload = json!({
            "workflow_command_id": delivery.request_id, "workflow_run_id": self.run_id(),
            "sequence": delivery.sequence, "sequence_span": delivery.sequence_span,
            "call_kind": delivery.call_kind,
        });
        if let Some(operation) = delivery.operation_sequence {
            payload["operation_sequence"] = json!(operation);
            payload["operation_sequence_span"] = json!(delivery.operation_sequence_span);
        }
        self.append("CooperativeCancellationDelivered", payload)?;
        if let Some(cancellation) = &mut self.cancellation {
            cancellation.delivered = true;
        }
        Ok(())
    }

    fn refuse_cancelled_scope(&self) -> Result<()> {
        if self.cancellation.as_ref().is_none_or(|it| it.delivered) {
            return Ok(());
        }
        for step in self.open.values() {
            let mut scope = step.command["cancellation_scope_id"]
                .as_str()
                .unwrap_or("root");
            while let Some(parent) = self.reached_scopes.get(scope) {
                if parent == "root" {
                    return Err(TestingError::ScopeCancellation.into());
                }
                scope = parent;
            }
        }
        Ok(())
    }

    fn waiting_for(&self) -> String {
        let names: Vec<String> = self.open.values().map(|step| name(&step.command)).collect();
        if names.is_empty() {
            "something".into()
        } else {
            names.join(", ")
        }
    }
}

/// The failure of a child workflow, as the Server gives it to the parent.
pub(super) fn child_failure(error: &Error) -> Value {
    let command = workflow_failure_command(error, None, false);
    let mut payload = event_payload(&command);
    payload["failure_category"] = json!("child_workflow");
    payload
}

fn event_payload(command: &Value) -> Value {
    let mut payload = command.clone();
    if let Some(payload) = payload.as_object_mut() {
        payload.remove("type");
    }
    payload
}

fn timestamp(time: jiff::Timestamp) -> String {
    time.strftime("%Y-%m-%dT%H:%M:%S%.6fZ").to_string()
}
