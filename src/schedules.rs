//! Durable schedules: start a workflow on a cron or interval spec through the
//! control plane's `/api/schedules` routes (Native Server, control-plane
//! OpenAPI 20 and later).
//!
//! The names follow the Go and TypeScript schedule clients:
//! [`Client::create_schedule`] returns a [`ScheduleHandle`] that describes,
//! updates, pauses, resumes, triggers, backfills and deletes the schedule and
//! reads its audit history, and [`Client::list_schedules`] pages schedules in
//! the client's namespace.

use std::collections::BTreeMap;

use jiff::Timestamp;
use serde::Serialize;
use serde_json::{json, Value};

use crate::{
    normalize_avro_arguments, path_segment, AvroValue, Boundary, Client, Error, RequestProtocol,
    Result, SearchAttributeUpdate, SearchAttributeUpdateError,
};

const MAX_SCHEDULE_ID_CHARS: usize = 128;
const MAX_NOTE_CHARS: usize = 1000;
const MAX_QUERY_BYTES: usize = 2048;
const MAX_LIST_PAGE_SIZE: u32 = 200;
const MAX_HISTORY_LIMIT: u32 = 500;
const MAX_JITTER_SECONDS: u64 = 3600;

fn invalid(message: impl Into<String>) -> Error {
    Error::InvalidScheduleOptions(message.into())
}

/// What a schedule does when it fires while the run it started last is still
/// open. The Server uses [`ScheduleOverlapPolicy::Skip`] when none is given.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ScheduleOverlapPolicy {
    /// Skip the fire (`skip`).
    Skip,
    /// Start one buffered run after the open run closes, skipping further
    /// fires meanwhile (`buffer_one`).
    BufferOne,
    /// Buffer every fire and start them in order (`buffer_all`).
    BufferAll,
    /// Request cancellation of the open run and start a new one
    /// (`cancel_other`).
    CancelOther,
    /// Terminate the open run and start a new one (`terminate_other`).
    TerminateOther,
    /// Start a new run alongside the open one (`allow_all`).
    AllowAll,
}

impl ScheduleOverlapPolicy {
    /// The wire value.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Skip => "skip",
            Self::BufferOne => "buffer_one",
            Self::BufferAll => "buffer_all",
            Self::CancelOther => "cancel_other",
            Self::TerminateOther => "terminate_other",
            Self::AllowAll => "allow_all",
        }
    }
}

/// One fixed interval of a [`ScheduleSpec`]: fire every `every_seconds`,
/// shifted by `offset_seconds`, counted from the Unix epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ScheduleInterval {
    /// Whole seconds between fires, at least 1.
    pub every_seconds: u64,
    /// Whole seconds to shift each fire by; zero sends no offset.
    pub offset_seconds: u64,
}

impl ScheduleInterval {
    /// Fire every `every_seconds` with no offset.
    pub fn every(every_seconds: u64) -> Self {
        Self {
            every_seconds,
            offset_seconds: 0,
        }
    }

    /// Shift each fire by `offset_seconds`.
    pub fn offset(mut self, offset_seconds: u64) -> Self {
        self.offset_seconds = offset_seconds;
        self
    }
}

/// When a schedule fires: at the earliest next time of any cron expression
/// or interval.
///
/// ```
/// use durable_workflow::{ScheduleInterval, ScheduleSpec};
///
/// let spec = ScheduleSpec::new()
///     .cron("0 3 * * *")
///     .interval(ScheduleInterval::every(3_600).offset(300))
///     .timezone("Europe/Budapest");
/// assert_eq!(spec.cron_expressions, ["0 3 * * *"]);
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ScheduleSpec {
    /// Five-field cron expressions, such as `0 3 * * *`, evaluated in
    /// `timezone`.
    pub cron_expressions: Vec<String>,
    /// Fixed intervals.
    pub intervals: Vec<ScheduleInterval>,
    /// The IANA zone of the cron expressions, such as `Europe/Budapest`.
    /// `None` uses UTC.
    pub timezone: Option<String>,
}

impl ScheduleSpec {
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a cron expression.
    pub fn cron(mut self, expression: impl Into<String>) -> Self {
        self.cron_expressions.push(expression.into());
        self
    }

    /// Add an interval.
    pub fn interval(mut self, interval: ScheduleInterval) -> Self {
        self.intervals.push(interval);
        self
    }

    /// Evaluate the cron expressions in an IANA time zone.
    pub fn timezone(mut self, timezone: impl Into<String>) -> Self {
        self.timezone = Some(timezone.into());
        self
    }

    fn wire(&self) -> Result<Value> {
        if self.cron_expressions.is_empty() && self.intervals.is_empty() {
            return Err(invalid(
                "a schedule spec needs a cron expression or an interval",
            ));
        }
        let mut wire = serde_json::Map::new();
        if !self.cron_expressions.is_empty() {
            if self
                .cron_expressions
                .iter()
                .any(|expression| expression.trim().is_empty())
            {
                return Err(invalid("schedule cron expressions must not be empty"));
            }
            wire.insert("cron_expressions".into(), json!(self.cron_expressions));
        }
        if !self.intervals.is_empty() {
            let mut intervals = Vec::with_capacity(self.intervals.len());
            for interval in &self.intervals {
                if interval.every_seconds == 0 {
                    return Err(invalid("a schedule interval is at least one second"));
                }
                let mut entry = json!({"every": format!("PT{}S", interval.every_seconds)});
                if interval.offset_seconds != 0 {
                    entry["offset"] = json!(format!("PT{}S", interval.offset_seconds));
                }
                intervals.push(entry);
            }
            wire.insert("intervals".into(), Value::Array(intervals));
        }
        if let Some(timezone) = &self.timezone {
            wire.insert("timezone".into(), json!(timezone));
        }
        Ok(Value::Object(wire))
    }
}

/// The workflow start a schedule issues each time it fires.
///
/// ```
/// use durable_workflow::{json, ScheduleAction};
///
/// let action = ScheduleAction::new("reports.nightly", json!(["eu"]))?
///     .task_queue("reports")
///     .execution_timeout_seconds(3_600);
/// assert_eq!(action.workflow_type, "reports.nightly");
/// # Ok::<(), durable_workflow::Error>(())
/// ```
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct ScheduleAction {
    /// The workflow's wire name.
    pub workflow_type: String,
    /// The task queue the started runs use, or `None` for the Server's
    /// default queue.
    pub task_queue: Option<String>,
    /// Caps each started execution, in whole seconds.
    pub execution_timeout_seconds: Option<u64>,
    /// Caps each started run, in whole seconds.
    pub run_timeout_seconds: Option<u64>,
    input: AvroValue,
}

impl ScheduleAction {
    /// Start `workflow_type` with `input`, encoded as each started run's
    /// workflow input the way [`Client::start_workflow`] encodes it. Pass
    /// `()` for no input.
    pub fn new<T: Serialize>(workflow_type: impl Into<String>, input: T) -> Result<Self> {
        Ok(Self {
            workflow_type: workflow_type.into(),
            task_queue: None,
            execution_timeout_seconds: None,
            run_timeout_seconds: None,
            input: normalize_avro_arguments(AvroValue::from_serialize(&input)?),
        })
    }

    /// Start the runs on `task_queue`.
    pub fn task_queue(mut self, task_queue: impl Into<String>) -> Self {
        self.task_queue = Some(task_queue.into());
        self
    }

    /// Cap each started execution at `seconds`.
    pub fn execution_timeout_seconds(mut self, seconds: u64) -> Self {
        self.execution_timeout_seconds = Some(seconds);
        self
    }

    /// Cap each started run at `seconds`.
    pub fn run_timeout_seconds(mut self, seconds: u64) -> Self {
        self.run_timeout_seconds = Some(seconds);
        self
    }

    fn wire(&self, client: &Client) -> Result<Value> {
        let workflow_type = self.workflow_type.trim();
        if workflow_type.is_empty() || workflow_type.len() > 255 {
            return Err(invalid("a schedule workflow type is 1 to 255 bytes"));
        }
        let mut wire = json!({
            "workflow_type": workflow_type,
            "input": client.encode_client_payload(&self.input, Boundary::WorkflowInput)?,
        });
        if let Some(queue) = &self.task_queue {
            let queue = queue.trim();
            if queue.is_empty() || queue.len() > 255 {
                return Err(invalid("a schedule task queue is 1 to 255 bytes"));
            }
            wire["task_queue"] = json!(queue);
        }
        for (field, seconds) in [
            ("execution_timeout_seconds", self.execution_timeout_seconds),
            ("run_timeout_seconds", self.run_timeout_seconds),
        ] {
            match seconds {
                Some(0) => return Err(invalid(format!("schedule {field} is at least 1"))),
                Some(seconds) => wire[field] = json!(seconds),
                None => {}
            }
        }
        Ok(wire)
    }
}

/// Search attributes for a schedule: values only, because a schedule seeds
/// them on every run it starts.
fn attribute_values(
    update: SearchAttributeUpdate,
    into: &mut BTreeMap<String, Value>,
) -> std::result::Result<(), SearchAttributeUpdateError> {
    for (key, value) in update.attributes {
        let value = value.into_json();
        if value.is_null() {
            return Err(SearchAttributeUpdateError::DeleteAtStart(key));
        }
        into.insert(key, value);
    }
    Ok(())
}

fn note(note: &str) -> Result<&str> {
    if note.chars().count() > MAX_NOTE_CHARS {
        return Err(invalid("a schedule note is at most 1000 characters"));
    }
    Ok(note)
}

fn validate_schedule_id(id: &str) -> Result<()> {
    if id.is_empty() || id.trim() != id || id.chars().count() > MAX_SCHEDULE_ID_CHARS {
        return Err(invalid(
            "a schedule ID is 1 to 128 characters without surrounding spaces",
        ));
    }
    Ok(())
}

/// Options for [`Client::create_schedule`].
///
/// ```
/// use durable_workflow::{
///     json, ScheduleAction, ScheduleOptions, ScheduleOverlapPolicy, ScheduleSpec,
///     SearchAttributeUpdate,
/// };
///
/// let options = ScheduleOptions::new(
///     ScheduleSpec::new().cron("0 3 * * *"),
///     ScheduleAction::new("reports.nightly", json!(["eu"]))?.task_queue("reports"),
/// )
/// .schedule_id("nightly-eu")
/// .overlap_policy(ScheduleOverlapPolicy::BufferOne)
/// .memo("owner", "finance")
/// .search_attributes(SearchAttributeUpdate::new().keyword("Region", "eu")?)?;
/// assert_eq!(options.schedule_id.as_deref(), Some("nightly-eu"));
/// # Ok::<(), durable_workflow::Error>(())
/// ```
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct ScheduleOptions {
    /// The schedule ID, 1 to 128 characters, or `None` for one the Server
    /// assigns.
    pub schedule_id: Option<String>,
    pub spec: ScheduleSpec,
    pub action: ScheduleAction,
    /// `None` uses the Server's default, [`ScheduleOverlapPolicy::Skip`].
    pub overlap_policy: Option<ScheduleOverlapPolicy>,
    /// Delay each fire by a random amount up to this many seconds, at most
    /// 3600.
    pub jitter_seconds: Option<u64>,
    /// Stop after this many fires, at least 1.
    pub max_runs: Option<u64>,
    /// Memo entries recorded on the schedule and copied to the runs it
    /// starts; sent only when there is one.
    pub memo: BTreeMap<String, Value>,
    /// Search attribute values seeded on every run the schedule starts and
    /// matched by schedule visibility queries; sent only when there is one.
    /// Native 3.71.0 and later check each against the namespace's registered
    /// type.
    pub search_attributes: BTreeMap<String, Value>,
    /// Create the schedule paused.
    pub paused: bool,
    /// A note of at most 1000 characters.
    pub note: Option<String>,
}

impl ScheduleOptions {
    /// A schedule that starts `action` on `spec`.
    pub fn new(spec: ScheduleSpec, action: ScheduleAction) -> Self {
        Self {
            schedule_id: None,
            spec,
            action,
            overlap_policy: None,
            jitter_seconds: None,
            max_runs: None,
            memo: BTreeMap::new(),
            search_attributes: BTreeMap::new(),
            paused: false,
            note: None,
        }
    }

    pub fn schedule_id(mut self, schedule_id: impl Into<String>) -> Self {
        self.schedule_id = Some(schedule_id.into());
        self
    }

    pub fn overlap_policy(mut self, policy: ScheduleOverlapPolicy) -> Self {
        self.overlap_policy = Some(policy);
        self
    }

    pub fn jitter_seconds(mut self, seconds: u64) -> Self {
        self.jitter_seconds = Some(seconds);
        self
    }

    pub fn max_runs(mut self, runs: u64) -> Self {
        self.max_runs = Some(runs);
        self
    }

    /// Add one memo entry, replacing an earlier value for the same key.
    pub fn memo(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.memo.insert(key.into(), value.into());
        self
    }

    /// Add the values of a typed [`SearchAttributeUpdate`], replacing
    /// earlier values for the same keys. A schedule only seeds values, so a
    /// [`SearchAttributeUpdate::delete`] entry returns
    /// [`SearchAttributeUpdateError::DeleteAtStart`].
    pub fn search_attributes(
        mut self,
        attributes: SearchAttributeUpdate,
    ) -> std::result::Result<Self, SearchAttributeUpdateError> {
        attribute_values(attributes, &mut self.search_attributes)?;
        Ok(self)
    }

    pub fn paused(mut self, paused: bool) -> Self {
        self.paused = paused;
        self
    }

    pub fn note(mut self, note: impl Into<String>) -> Self {
        self.note = Some(note.into());
        self
    }
}

/// The fields [`ScheduleHandle::update`] changes; `None` fields stay as they
/// are.
///
/// ```
/// use durable_workflow::{ScheduleSpec, ScheduleUpdate};
///
/// let update = ScheduleUpdate::new()
///     .spec(ScheduleSpec::new().cron("30 3 * * *"))
///     .clear_search_attributes()
///     .note("moved to 03:30");
/// assert_eq!(update.search_attributes, Some(Default::default()));
/// ```
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct ScheduleUpdate {
    pub spec: Option<ScheduleSpec>,
    pub action: Option<ScheduleAction>,
    pub overlap_policy: Option<ScheduleOverlapPolicy>,
    pub jitter_seconds: Option<u64>,
    pub max_runs: Option<u64>,
    /// A new memo; an empty map clears it.
    pub memo: Option<BTreeMap<String, Value>>,
    /// New search attribute values, replacing the old ones; an empty map
    /// clears them.
    pub search_attributes: Option<BTreeMap<String, Value>>,
    pub note: Option<String>,
}

impl ScheduleUpdate {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn spec(mut self, spec: ScheduleSpec) -> Self {
        self.spec = Some(spec);
        self
    }

    pub fn action(mut self, action: ScheduleAction) -> Self {
        self.action = Some(action);
        self
    }

    pub fn overlap_policy(mut self, policy: ScheduleOverlapPolicy) -> Self {
        self.overlap_policy = Some(policy);
        self
    }

    pub fn jitter_seconds(mut self, seconds: u64) -> Self {
        self.jitter_seconds = Some(seconds);
        self
    }

    pub fn max_runs(mut self, runs: u64) -> Self {
        self.max_runs = Some(runs);
        self
    }

    /// Add one entry to the replacement memo.
    pub fn memo(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.memo
            .get_or_insert_with(BTreeMap::new)
            .insert(key.into(), value.into());
        self
    }

    /// Clear the memo.
    pub fn clear_memo(mut self) -> Self {
        self.memo = Some(BTreeMap::new());
        self
    }

    /// Add values to the replacement search attributes. A
    /// [`SearchAttributeUpdate::delete`] entry returns
    /// [`SearchAttributeUpdateError::DeleteAtStart`]; use
    /// [`ScheduleUpdate::clear_search_attributes`] to remove them all.
    pub fn search_attributes(
        mut self,
        attributes: SearchAttributeUpdate,
    ) -> std::result::Result<Self, SearchAttributeUpdateError> {
        attribute_values(
            attributes,
            self.search_attributes.get_or_insert_with(BTreeMap::new),
        )?;
        Ok(self)
    }

    /// Clear the search attributes.
    pub fn clear_search_attributes(mut self) -> Self {
        self.search_attributes = Some(BTreeMap::new());
        self
    }

    pub fn note(mut self, note: impl Into<String>) -> Self {
        self.note = Some(note.into());
        self
    }

    /// Add the set fields to `body`.
    fn wire(&self, client: &Client, body: &mut Value) -> Result<()> {
        if let Some(spec) = &self.spec {
            body["spec"] = spec.wire()?;
        }
        if let Some(action) = &self.action {
            body["action"] = action.wire(client)?;
        }
        if let Some(policy) = self.overlap_policy {
            body["overlap_policy"] = json!(policy.as_str());
        }
        if let Some(jitter) = self.jitter_seconds {
            if jitter > MAX_JITTER_SECONDS {
                return Err(invalid("schedule jitter is at most 3600 seconds"));
            }
            body["jitter_seconds"] = json!(jitter);
        }
        if let Some(runs) = self.max_runs {
            if runs == 0 {
                return Err(invalid("schedule max_runs is at least 1"));
            }
            body["max_runs"] = json!(runs);
        }
        for (field, values) in [
            ("memo", &self.memo),
            ("search_attributes", &self.search_attributes),
        ] {
            if let Some(values) = values {
                if field == "search_attributes" {
                    if let Some((key, _)) = values.iter().find(|(_, value)| value.is_null()) {
                        return Err(SearchAttributeUpdateError::DeleteAtStart(key.clone()).into());
                    }
                }
                body[field] = json!(values);
            }
        }
        if let Some(text) = &self.note {
            body["note"] = json!(note(text)?);
        }
        Ok(())
    }
}

/// One interval of a described schedule, as the Server reports it in ISO
/// 8601 (for example `PT1H`).
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ScheduleIntervalDescription {
    pub every: String,
    pub offset: Option<String>,
}

/// A schedule as the Server describes it. Fields this release doesn't name
/// are in `raw`.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct ScheduleDescription {
    pub schedule_id: String,
    /// `active` or `paused`; a newer Server may report another status.
    pub status: String,
    pub cron_expressions: Vec<String>,
    pub intervals: Vec<ScheduleIntervalDescription>,
    pub timezone: Option<String>,
    pub workflow_type: Option<String>,
    pub task_queue: Option<String>,
    pub execution_timeout_seconds: Option<u64>,
    pub run_timeout_seconds: Option<u64>,
    pub overlap_policy: Option<String>,
    pub note: Option<String>,
    pub jitter_seconds: Option<u64>,
    pub max_runs: Option<u64>,
    /// Fires left before the schedule stops, when `max_runs` is set.
    pub remaining_actions: Option<u64>,
    pub fires_count: u64,
    /// Fires that failed to start a workflow.
    pub failures_count: u64,
    pub next_fire_at: Option<Timestamp>,
    pub last_fired_at: Option<Timestamp>,
    pub paused_at: Option<Timestamp>,
    pub created_at: Option<Timestamp>,
    pub updated_at: Option<Timestamp>,
    /// The workflow ID of the run the schedule started last.
    pub latest_workflow_id: Option<String>,
    pub memo: BTreeMap<String, Value>,
    pub search_attributes: BTreeMap<String, Value>,
    /// The Server's whole answer.
    pub raw: Value,
}

fn text(value: &Value) -> Option<String> {
    value
        .as_str()
        .filter(|text| !text.is_empty())
        .map(str::to_string)
}

fn time(value: &Value) -> Option<Timestamp> {
    value.as_str().and_then(|text| text.parse().ok())
}

/// PHP encodes an empty map as `[]`.
fn map(value: &Value) -> BTreeMap<String, Value> {
    value
        .as_object()
        .map(|object| object.clone().into_iter().collect())
        .unwrap_or_default()
}

impl ScheduleDescription {
    fn from_wire(answer: Value) -> Self {
        let spec = &answer["spec"];
        let action = &answer["action"];
        Self {
            schedule_id: text(&answer["schedule_id"]).unwrap_or_default(),
            status: text(&answer["status"]).unwrap_or_else(|| "unknown".into()),
            cron_expressions: spec["cron_expressions"]
                .as_array()
                .map(|items| items.iter().filter_map(text).collect())
                .unwrap_or_default(),
            intervals: spec["intervals"]
                .as_array()
                .map(|items| {
                    items
                        .iter()
                        .map(|item| ScheduleIntervalDescription {
                            every: text(&item["every"]).unwrap_or_default(),
                            offset: text(&item["offset"]),
                        })
                        .collect()
                })
                .unwrap_or_default(),
            timezone: text(&spec["timezone"]),
            workflow_type: text(&action["workflow_type"]),
            task_queue: text(&action["task_queue"]),
            execution_timeout_seconds: action["execution_timeout_seconds"].as_u64(),
            run_timeout_seconds: action["run_timeout_seconds"].as_u64(),
            overlap_policy: text(&answer["overlap_policy"]),
            note: text(&answer["note"]),
            jitter_seconds: answer["jitter_seconds"].as_u64(),
            max_runs: answer["max_runs"].as_u64(),
            remaining_actions: answer["remaining_actions"].as_u64(),
            fires_count: answer["fires_count"].as_u64().unwrap_or(0),
            failures_count: answer["failures_count"].as_u64().unwrap_or(0),
            next_fire_at: time(&answer["next_fire_at"]),
            last_fired_at: time(&answer["last_fired_at"]),
            paused_at: time(&answer["paused_at"]),
            created_at: time(&answer["created_at"]),
            updated_at: time(&answer["updated_at"]),
            latest_workflow_id: text(&answer["latest_workflow_instance_id"]),
            memo: map(&answer["memo"]),
            search_attributes: map(&answer["search_attributes"]),
            raw: answer,
        }
    }
}

/// Filters and paging for [`Client::list_schedules`]. The default lists
/// every schedule in the client's namespace.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ScheduleListOptions {
    /// `active` or `paused`.
    pub status: Option<String>,
    /// Only schedules that start this workflow type.
    pub workflow_type: Option<String>,
    /// A visibility query over schedules, at most 2048 bytes. Native 3.71.0
    /// and later match registered search attributes in it.
    pub query: Option<String>,
    /// Page size, 1 to 200.
    pub page_size: Option<u32>,
    /// The previous page's [`SchedulePage::next_page_token`].
    pub next_page_token: Option<String>,
}

impl ScheduleListOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn status(mut self, status: impl Into<String>) -> Self {
        self.status = Some(status.into());
        self
    }

    pub fn workflow_type(mut self, workflow_type: impl Into<String>) -> Self {
        self.workflow_type = Some(workflow_type.into());
        self
    }

    pub fn query(mut self, query: impl Into<String>) -> Self {
        self.query = Some(query.into());
        self
    }

    pub fn page_size(mut self, page_size: u32) -> Self {
        self.page_size = Some(page_size);
        self
    }

    pub fn next_page_token(mut self, token: impl Into<String>) -> Self {
        self.next_page_token = Some(token.into());
        self
    }
}

/// One page of schedules.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct SchedulePage {
    pub schedules: Vec<ScheduleDescription>,
    /// The token for the next page, or `None` on the last page.
    pub next_page_token: Option<String>,
}

/// What [`ScheduleHandle::trigger`] did.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct ScheduleTriggerResult {
    /// `triggered`, `buffered`, `buffer_full` or `skipped`.
    pub outcome: Option<String>,
    /// The started workflow ID, when a run started.
    pub workflow_id: Option<String>,
    /// The started run ID, when a run started.
    pub run_id: Option<String>,
    /// Why no run started, when none did.
    pub reason: Option<String>,
    /// The buffer's depth after a buffered fire.
    pub buffer_depth: Option<u64>,
    pub raw: Value,
}

/// What [`ScheduleHandle::backfill`] did.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct ScheduleBackfillResult {
    pub outcome: Option<String>,
    /// How many fires it attempted.
    pub fires_attempted: u64,
    pub raw: Value,
}

/// Paging for [`ScheduleHandle::history`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ScheduleHistoryOptions {
    /// The most events a page holds, 1 to 500. `None` uses the Server's
    /// default of 100.
    pub limit: Option<u32>,
    /// Continue after this sequence, such as
    /// [`ScheduleHistoryPage::next_cursor`].
    pub after_sequence: Option<u64>,
}

impl ScheduleHistoryOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn limit(mut self, limit: u32) -> Self {
        self.limit = Some(limit);
        self
    }

    pub fn after_sequence(mut self, sequence: u64) -> Self {
        self.after_sequence = Some(sequence);
        self
    }
}

/// One schedule lifecycle event, such as `ScheduleCreated`,
/// `SchedulePaused` or `ScheduleTriggered`.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct ScheduleHistoryEvent {
    pub sequence: u64,
    pub event_type: String,
    pub recorded_at: Option<Timestamp>,
    pub workflow_id: Option<String>,
    pub run_id: Option<String>,
    pub payload: Value,
}

/// One page of a schedule's audit history, oldest first.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct ScheduleHistoryPage {
    pub events: Vec<ScheduleHistoryEvent>,
    /// Another page follows; pass `next_cursor` as
    /// [`ScheduleHistoryOptions::after_sequence`].
    pub has_more: bool,
    pub next_cursor: Option<u64>,
}

/// One schedule in its client's namespace. Get one from
/// [`Client::create_schedule`] or [`Client::schedule_handle`]. Each method
/// sends one request and doesn't retry it.
#[derive(Clone, Debug)]
pub struct ScheduleHandle {
    client: Client,
    schedule_id: String,
}

impl ScheduleHandle {
    /// The schedule ID.
    pub fn schedule_id(&self) -> &str {
        &self.schedule_id
    }

    async fn call(
        &self,
        method: reqwest::Method,
        suffix: &str,
        body: Option<&Value>,
    ) -> Result<Value> {
        let path = format!(
            "/schedules/{}{suffix}",
            path_segment("schedule_id", &self.schedule_id)?
        );
        self.client
            .request_json(method, &path, RequestProtocol::ControlPlane, body)
            .await
    }

    /// The Server's view of the schedule.
    pub async fn describe(&self) -> Result<ScheduleDescription> {
        let answer = self.call(reqwest::Method::GET, "", None).await?;
        Ok(ScheduleDescription::from_wire(answer))
    }

    /// Change the fields set in `update`. Runs the schedule already started
    /// are unaffected.
    pub async fn update(&self, update: ScheduleUpdate) -> Result<()> {
        let mut body = json!({});
        update.wire(&self.client, &mut body)?;
        self.call(reqwest::Method::PUT, "", Some(&body)).await?;
        Ok(())
    }

    /// Stop the schedule from firing until [`ScheduleHandle::resume`], with an
    /// optional note. Runs it already started keep running.
    pub async fn pause(&self, note: Option<&str>) -> Result<()> {
        self.control("/pause", note).await
    }

    /// Let a paused schedule fire again, with an optional note.
    pub async fn resume(&self, note: Option<&str>) -> Result<()> {
        self.control("/resume", note).await
    }

    async fn control(&self, suffix: &str, text: Option<&str>) -> Result<()> {
        let mut body = json!({});
        if let Some(text) = text {
            body["note"] = json!(note(text)?);
        }
        self.call(reqwest::Method::POST, suffix, Some(&body))
            .await?;
        Ok(())
    }

    /// Fire the schedule now. An overlap policy applies to this fire only.
    pub async fn trigger(
        &self,
        overlap_policy: Option<ScheduleOverlapPolicy>,
    ) -> Result<ScheduleTriggerResult> {
        let mut body = json!({});
        if let Some(policy) = overlap_policy {
            body["overlap_policy"] = json!(policy.as_str());
        }
        let answer = self
            .call(reqwest::Method::POST, "/trigger", Some(&body))
            .await?;
        Ok(ScheduleTriggerResult {
            outcome: text(&answer["outcome"]),
            workflow_id: text(&answer["workflow_id"]),
            run_id: text(&answer["run_id"]),
            reason: text(&answer["reason"]),
            buffer_depth: answer["buffer_depth"].as_u64(),
            raw: answer,
        })
    }

    /// Make the fires the spec would have made in `[start, end)`. An overlap
    /// policy applies to these fires only.
    pub async fn backfill(
        &self,
        start: Timestamp,
        end: Timestamp,
        overlap_policy: Option<ScheduleOverlapPolicy>,
    ) -> Result<ScheduleBackfillResult> {
        if end <= start {
            return Err(invalid("a schedule backfill needs a start before its end"));
        }
        let mut body = json!({"start_time": start.to_string(), "end_time": end.to_string()});
        if let Some(policy) = overlap_policy {
            body["overlap_policy"] = json!(policy.as_str());
        }
        let answer = self
            .call(reqwest::Method::POST, "/backfill", Some(&body))
            .await?;
        Ok(ScheduleBackfillResult {
            outcome: text(&answer["outcome"]),
            fires_attempted: answer["fires_attempted"].as_u64().unwrap_or(0),
            raw: answer,
        })
    }

    /// Delete the schedule. Runs it already started keep running, and its
    /// history stays readable.
    pub async fn delete(&self) -> Result<()> {
        self.call(reqwest::Method::DELETE, "", None).await?;
        Ok(())
    }

    /// One page of the schedule's audit history, which outlives a deleted
    /// schedule.
    pub async fn history(&self, options: ScheduleHistoryOptions) -> Result<ScheduleHistoryPage> {
        let mut query = Vec::new();
        if let Some(limit) = options.limit {
            if !(1..=MAX_HISTORY_LIMIT).contains(&limit) {
                return Err(invalid("a schedule history limit is from 1 to 500"));
            }
            query.push(format!("limit={limit}"));
        }
        if let Some(after) = options.after_sequence {
            query.push(format!("after_sequence={after}"));
        }
        let suffix = if query.is_empty() {
            "/history".to_string()
        } else {
            format!("/history?{}", query.join("&"))
        };
        let answer = self.call(reqwest::Method::GET, &suffix, None).await?;
        let events = answer["events"]
            .as_array()
            .map(|events| {
                events
                    .iter()
                    .map(|event| ScheduleHistoryEvent {
                        sequence: event["sequence"].as_u64().unwrap_or(0),
                        event_type: text(&event["event_type"]).unwrap_or_default(),
                        recorded_at: time(&event["recorded_at"]),
                        workflow_id: text(&event["workflow_instance_id"]),
                        run_id: text(&event["workflow_run_id"]),
                        payload: event["payload"].clone(),
                    })
                    .collect()
            })
            .unwrap_or_default();
        Ok(ScheduleHistoryPage {
            events,
            has_more: answer["has_more"].as_bool().unwrap_or(false),
            next_cursor: answer["next_cursor"].as_u64(),
        })
    }
}

impl Client {
    /// A handle to an existing schedule. It makes no request.
    pub fn schedule_handle(&self, schedule_id: impl Into<String>) -> Result<ScheduleHandle> {
        let schedule_id = schedule_id.into();
        validate_schedule_id(&schedule_id)?;
        Ok(ScheduleHandle {
            client: self.clone(),
            schedule_id,
        })
    }

    /// Create a schedule and return its handle.
    ///
    /// The options are checked before anything is sent and return
    /// [`Error::InvalidScheduleOptions`]. The Server refuses an ID already in
    /// use with `409 schedule_already_exists` (see
    /// [`Error::is_schedule_already_exists`]), an invalid spec with `422`
    /// `invalid_schedule_spec` or `invalid_cron_expression`, and a search
    /// attribute that isn't registered with its type with `422`; each is an
    /// [`Error::Http`].
    ///
    /// ```no_run
    /// # async fn create(client: &durable_workflow::Client) -> durable_workflow::Result<()> {
    /// use durable_workflow::{json, ScheduleAction, ScheduleOptions, ScheduleSpec};
    ///
    /// let schedule = client
    ///     .create_schedule(
    ///         ScheduleOptions::new(
    ///             ScheduleSpec::new().cron("0 3 * * *").timezone("Europe/Budapest"),
    ///             ScheduleAction::new("reports.nightly", json!(["eu"]))?.task_queue("reports"),
    ///         )
    ///         .schedule_id("nightly-eu"),
    ///     )
    ///     .await?;
    /// schedule.trigger(None).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn create_schedule(&self, options: ScheduleOptions) -> Result<ScheduleHandle> {
        if let Some(id) = &options.schedule_id {
            validate_schedule_id(id)?;
        }
        let mut body = json!({
            "spec": options.spec.wire()?,
            "action": options.action.wire(self)?,
        });
        if let Some(id) = &options.schedule_id {
            body["schedule_id"] = json!(id);
        }
        let fields = ScheduleUpdate {
            overlap_policy: options.overlap_policy,
            jitter_seconds: options.jitter_seconds,
            max_runs: options.max_runs,
            memo: (!options.memo.is_empty()).then(|| options.memo.clone()),
            search_attributes: (!options.search_attributes.is_empty())
                .then(|| options.search_attributes.clone()),
            note: options.note.clone(),
            ..ScheduleUpdate::default()
        };
        fields.wire(self, &mut body)?;
        if options.paused {
            body["paused"] = json!(true);
        }
        let answer: Value = self
            .request_json(
                reqwest::Method::POST,
                "/schedules",
                RequestProtocol::ControlPlane,
                Some(&body),
            )
            .await?;
        let id = text(&answer["schedule_id"])
            .filter(|id| {
                options
                    .schedule_id
                    .as_ref()
                    .is_none_or(|wanted| wanted == id)
            })
            .ok_or_else(|| {
                Error::InvalidScheduleResponse(
                    "the create answer names another schedule or none".into(),
                )
            })?;
        Ok(ScheduleHandle {
            client: self.clone(),
            schedule_id: id,
        })
    }

    /// One page of schedules in the client's namespace.
    pub async fn list_schedules(&self, options: ScheduleListOptions) -> Result<SchedulePage> {
        let mut url = reqwest::Url::parse("http://sdk.invalid/schedules")
            .expect("static query serializer origin");
        {
            let mut query = url.query_pairs_mut();
            if let Some(status) = &options.status {
                query.append_pair("status", status);
            }
            if let Some(workflow_type) = &options.workflow_type {
                query.append_pair("workflow_type", workflow_type);
            }
            if let Some(text) = &options.query {
                if text.len() > MAX_QUERY_BYTES {
                    return Err(invalid("a schedule query is at most 2048 bytes"));
                }
                query.append_pair("query", text);
            }
            if let Some(page_size) = options.page_size {
                if !(1..=MAX_LIST_PAGE_SIZE).contains(&page_size) {
                    return Err(invalid("a schedule page size is from 1 to 200"));
                }
                query.append_pair("page_size", &page_size.to_string());
            }
            if let Some(token) = &options.next_page_token {
                query.append_pair("next_page_token", token);
            }
        }
        let path = match url.query().filter(|query| !query.is_empty()) {
            Some(query) => format!("/schedules?{query}"),
            None => "/schedules".to_string(),
        };
        let answer: Value = self
            .request_json(
                reqwest::Method::GET,
                &path,
                RequestProtocol::ControlPlane,
                Option::<&Value>::None,
            )
            .await?;
        let schedules = answer["schedules"]
            .as_array()
            .ok_or_else(|| {
                Error::InvalidScheduleResponse("a schedule page has no schedules".into())
            })?
            .iter()
            .cloned()
            .map(ScheduleDescription::from_wire)
            .collect();
        Ok(SchedulePage {
            schedules,
            next_page_token: text(&answer["next_page_token"]),
        })
    }
}

impl Error {
    /// Whether the Server refused a schedule create because the ID is
    /// already in use (HTTP 409, `reason: "schedule_already_exists"`).
    pub fn is_schedule_already_exists(&self) -> bool {
        self.http_refusal(409, "schedule_already_exists")
    }

    /// Whether the Server found no schedule with the handle's ID (HTTP 404,
    /// `reason: "schedule_not_found"`).
    pub fn is_schedule_not_found(&self) -> bool {
        self.http_refusal(404, "schedule_not_found")
    }

    pub(crate) fn http_refusal(&self, expected: u16, reason: &str) -> bool {
        let Self::Http { status, body } = self else {
            return false;
        };
        status.as_u16() == expected
            && serde_json::from_str::<Value>(body).is_ok_and(|body| body["reason"] == reason)
    }
}
