use super::{portable_history, TestingError};
use crate::{
    declared_payload_codec, decode_wire_avro_value, encode_typed_envelope, json,
    normalize_avro_arguments, path_segment, validate_history_payloads,
    validate_optional_inbound_payload, validate_payload_codec, validate_query_task_payloads,
    value_as_u64, AvroValue, Client, HistoryEvent, QueryTask, RequestProtocol, Result, Value,
    WorkflowTask, DEFAULT_CODEC, HAS_TURNS,
};
use serde::Serialize;
use std::collections::HashMap;

const HISTORY_EXPORT_SCHEMA: &str = "durable-workflow.v2.history-export";

/// Recorded workflow input and history, independent of a live Server.
#[derive(Clone, Debug)]
pub struct WorkflowHistory {
    pub(super) task: WorkflowTask,
    pub(super) task_queue: Option<String>,
    pub(super) replay_clock: Option<Value>,
    original_export: Option<Value>,
    /// Imported from a single-run export bundle, whose events may omit the
    /// namespace that the Worker API sends on every event.
    pub(super) export_bundle: bool,
}

pub(super) fn invalid(message: &str) -> crate::Error {
    TestingError::InvalidHistory(message.into()).into()
}

fn refuse_turns(history: &Value) -> Result<()> {
    if history["schema"] == HISTORY_EXPORT_SCHEMA
        && history
            .get("schema_version")
            .is_some_and(|revision| !matches!(revision.as_u64(), Some(1..=3)))
    {
        return Err(invalid("unsupported history export revision"));
    }
    if ["workflow_task_turns", "workflow_task_turn_inputs"]
        .iter()
        .any(|&field| {
            history
                .get(field)
                .is_some_and(|entries| !entries.as_array().is_some_and(Vec::is_empty))
        })
        || history.get("workflow_task_open_turn").is_some()
    {
        return Err(invalid(
            HAS_TURNS,
        ));
    }
    let events = [history, &history["history_events"], &history["events"]];
    if events
        .iter()
        .filter_map(|events| events.as_array())
        .flatten()
        .any(|event| {
            event.get("event_type").or_else(|| event.get("type"))
                == Some(&json!("SdkBehaviorFlagsActivated"))
        })
    {
        return Err(invalid(HAS_TURNS));
    }
    Ok(())
}

fn check_activity_causes(events: &[HistoryEvent], allow_causes: bool) -> Result<()> {
    for event in events.iter().filter(|event| {
        matches!(
            event.event_type.as_str(),
            "ActivityFailed" | "ActivityRetryScheduled"
        )
    }) {
        let exception = &event.payload["exception"];
        if exception.get("causes").is_none() {
            continue;
        }
        if !allow_causes {
            return Err(invalid(
                "activity failure causes require a portable history export",
            ));
        }
        if crate::activity_error::recorded_causes(exception).is_none() {
            return Err(invalid("invalid recorded activity failure causes"));
        }
    }
    Ok(())
}

impl WorkflowHistory {
    /// Import a `dw workflow:history-export` or SDK export bundle.
    /// Payloads must be present and resolved; redacted/pruned input is refused.
    pub fn from_export(export: Value) -> Result<Self> {
        if portable_history::is_candidate(&export) {
            return Self::from_portable_export(export, None);
        }
        refuse_turns(&export)?;
        Self::decode_export(&export)
    }

    /// Verify and import a complete portable revision-1 history envelope.
    ///
    /// Supply the signing key for a signed envelope. Supplying a key requires
    /// a valid signature.
    /// Use [`Self::from_portable_export_json`] when reading original JSON bytes
    /// so that duplicate object keys can be refused before parsing.
    pub fn from_portable_export(export: Value, signing_key: Option<&str>) -> Result<Self> {
        let body = portable_history::verified_body(&export, signing_key)?;
        refuse_turns(body)?;
        let mut history = Self::decode_body(body, true)?;
        history.export_bundle = true;
        history.original_export = Some(export);
        Ok(history)
    }

    /// Import JSON bytes using the same checks as
    /// [`Self::from_portable_export`]. Duplicate keys anywhere in the
    /// envelope are rejected before the document is converted to a value.
    pub fn from_portable_export_json(export: &[u8], signing_key: Option<&str>) -> Result<Self> {
        let export = portable_history::parse_json(export)?;
        Self::from_portable_export(export, signing_key)
    }

    fn decode_export(export: &Value) -> Result<Self> {
        if export["schema"] != HISTORY_EXPORT_SCHEMA {
            return Err(invalid("expected durable-workflow.v2.history-export"));
        }
        let mut history = Self::decode_body(export, false)?;
        history.export_bundle = true;
        Ok(history)
    }

    fn decode_body(export: &Value, allow_causes: bool) -> Result<Self> {
        if export
            .pointer("/redaction/paths")
            .and_then(Value::as_array)
            .is_some_and(|paths| !paths.is_empty())
        {
            return Err(invalid("replay requires an unredacted history export"));
        }
        let events: Vec<HistoryEvent> = serde_json::from_value(
            export
                .get("history_events")
                .cloned()
                .ok_or_else(|| invalid("missing history_events"))?,
        )?;
        check_activity_causes(&events, allow_causes)?;
        let started = events
            .iter()
            .find(|event| event.event_type == "WorkflowStarted");
        let workflow_type = export["workflow"]["workflow_type"]
            .as_str()
            .or_else(|| started.and_then(|event| event.payload["workflow_type"].as_str()))
            .filter(|value| !value.is_empty())
            .ok_or_else(|| invalid("missing workflow type"))?;
        let codec = export["payloads"]["codec"]
            .as_str()
            .unwrap_or(DEFAULT_CODEC);
        let input = export
            .pointer("/payloads/arguments/data")
            .filter(|value| !value.is_null())
            .or_else(|| started.and_then(|event| event.payload.get("arguments")))
            .ok_or_else(|| {
                invalid(
                    "workflow input is unavailable; from_history accepts explicit original input",
                )
            })?;
        let input = decode_wire_avro_value(input, codec)?;
        let mut query: QueryTask = serde_json::from_value(json!({
            "query_task_id":"offline", "workflow_type":workflow_type, "query_name":"offline",
            "payload_codec":codec, "workflow_arguments":encode_typed_envelope(&normalize_avro_arguments(input),codec)?,
            "history_events":events,
        }))?;
        validate_query_task_payloads(&query)?;
        validate_export_payloads(export, &query.payload_codec)?;
        enrich_from_export(&mut query, export)?;
        for event in &mut query.history_events {
            if event.event_type == "WorkflowCompleted"
                && event.payload.get("output").is_none_or(Value::is_null)
            {
                if let Some(output) = export
                    .pointer("/payloads/output/data")
                    .filter(|value| !value.is_null())
                {
                    event.payload["output"] = output.clone();
                }
            }
        }
        let queue = export["workflow"]["queue"]
            .as_str()
            .or_else(|| started.and_then(|event| event.payload["task_queue"].as_str()))
            .map(str::to_string);
        let mut history = Self::build(
            workflow_type,
            query.workflow_arguments,
            query.history_events,
            export["workflow"]["instance_id"].as_str(),
            export["workflow"]["run_id"].as_str(),
            queue,
        )?;
        history.replay_clock = crate::replay_clock::exported_entry(&export["workflow"]);
        Ok(history)
    }

    /// Import all pages of the Server history API, supplying original input.
    /// Also accepts an array of events. A remaining page token is refused.
    pub fn from_history<T: Serialize>(
        workflow_type: &str,
        input: T,
        history: Value,
    ) -> Result<Self> {
        if portable_history::is_candidate(&history) {
            return Err(invalid(
                "portable replay requires an intact export envelope",
            ));
        }
        refuse_turns(&history)?;
        if history
            .get("next_page_token")
            .is_some_and(|token| !token.is_null() && token.as_str() != Some(""))
        {
            return Err(invalid(
                "history has another page; combine all pages before replay",
            ));
        }
        let raw = if history.is_array() {
            history.clone()
        } else {
            history
                .get("events")
                .or_else(|| history.get("history_events"))
                .cloned()
                .ok_or_else(|| invalid("missing events"))?
        };
        let events: Vec<HistoryEvent> = serde_json::from_value(raw)?;
        check_activity_causes(&events, false)?;
        let queue = events
            .iter()
            .find(|event| event.event_type == "WorkflowStarted")
            .and_then(|event| event.payload["task_queue"].as_str())
            .map(str::to_string);
        let input = normalize_avro_arguments(AvroValue::from_serialize(&input)?);
        Self::build(
            workflow_type,
            Some(encode_typed_envelope(&input, DEFAULT_CODEC)?),
            events,
            history["workflow_id"].as_str(),
            history["run_id"].as_str(),
            queue,
        )
    }

    fn build(
        workflow_type: &str,
        input: Option<Value>,
        events: Vec<HistoryEvent>,
        workflow_id: Option<&str>,
        run_id: Option<&str>,
        task_queue: Option<String>,
    ) -> Result<Self> {
        if workflow_type.trim().is_empty() {
            return Err(invalid("workflow type must not be empty"));
        }
        for event in &events {
            let field = match event.event_type.as_str() {
                "ActivityCompleted" | "SideEffectRecorded" => Some("result"),
                "WorkflowCompleted" => Some("output"),
                "ChildRunCompleted" if event.payload.get("output").is_none_or(Value::is_null) => {
                    Some("result")
                }
                _ => None,
            };
            if field.is_some_and(|field| event.payload.get(field).is_none_or(Value::is_null)) {
                return Err(invalid("a recorded result is missing or redacted"));
            }
        }
        let task = serde_json::from_value(json!({
            "task_id":"offline-replay", "workflow_command_id":"offline-replay",
            "workflow_type":workflow_type, "workflow_id":workflow_id, "run_id":run_id,
            "payload_codec":DEFAULT_CODEC, "arguments":input, "history_events":events,
        }))?;
        Ok(Self {
            task,
            task_queue,
            replay_clock: None,
            original_export: None,
            export_bundle: false,
        })
    }

    /// Override task-queue context omitted by a raw history response.
    pub fn task_queue(mut self, queue: impl Into<String>) -> Self {
        self.task_queue = Some(queue.into());
        self
    }

    /// Say when the run started, for a history that doesn't say it itself.
    ///
    /// Only needed after [`Self::from_history`], and only for a workflow that
    /// reads [`crate::WorkflowContext::replay_now`] before its first step. An
    /// export names the start itself. `carrier` is the `replay_clock` of one of
    /// the run's workflow tasks. One of another run is refused.
    pub fn replay_clock(mut self, carrier: Value) -> Result<Self> {
        if crate::replay_clock::entry_for(Some(&carrier), self.task.run_id.as_deref()).is_none() {
            return Err(invalid(
                "replay_clock must be a v1 WorkerReplayClock object for this history's run",
            ));
        }
        self.replay_clock = Some(carrier);
        Ok(self)
    }

    pub(super) fn replay_entry(&self) -> Option<crate::wire_time::Timestamp> {
        crate::replay_clock::entry_for(self.replay_clock.as_ref(), self.task.run_id.as_deref())
    }

    /// The time of the last event.
    pub(super) fn last_time(&self) -> Option<jiff::Timestamp> {
        self.events()
            .last()?
            .raw
            .get("timestamp")?
            .as_str()?
            .parse()
            .ok()
    }

    pub fn workflow_type(&self) -> &str {
        &self.task.workflow_type
    }
    #[cfg(test)]
    pub(crate) fn into_task(self) -> WorkflowTask {
        self.task
    }
    pub fn events(&self) -> &[HistoryEvent] {
        &self.task.history_events
    }

    /// Produce a portable self-contained export of this test history.
    pub fn export(&self) -> Value {
        if let Some(export) = &self.original_export {
            return export.clone();
        }
        json!({"schema":HISTORY_EXPORT_SCHEMA,
            "history_complete":self.events().iter().any(|event|matches!(event.event_type.as_str(),"WorkflowCompleted"|"WorkflowFailed"|"WorkflowContinuedAsNew")),
            "workflow":{"instance_id":self.task.workflow_id,"run_id":self.task.run_id,
                "workflow_type":self.task.workflow_type,"queue":self.task_queue},
            "payloads":{"codec":DEFAULT_CODEC,"arguments":{"available":true,"data":self.task.arguments}},
            "history_events":self.task.history_events})
    }
}

impl Client {
    /// Download a history bundle using the Server's default export revision.
    ///
    /// A run whose history retains activity failure causes has no bundle
    /// form: the Server refuses it with HTTP 409
    /// `history_export_portable_envelope_required`. Use
    /// [`Self::export_portable_workflow_history`] for such runs.
    pub async fn export_workflow_history(&self, workflow_id: &str, run_id: &str) -> Result<Value> {
        let path = format!(
            "/workflows/{}/runs/{}/history/export",
            path_segment("workflow_id", workflow_id)?,
            path_segment("run_id", run_id)?
        );
        self.request_json(
            reqwest::Method::GET,
            &path,
            RequestProtocol::ControlPlane,
            Option::<&Value>::None,
        )
        .await
    }

    /// Download the portable revision-1 history envelope
    /// (`durable-workflow.portable.history-export`) and verify its four
    /// members, schema, revision and outer integrity.
    ///
    /// The envelope carries any run, including one whose activity failures
    /// retain a cause list. Supply the Server's export signing key to require
    /// and verify a signature. Replay the result with
    /// [`WorkflowHistory::from_portable_export`].
    pub async fn export_portable_workflow_history(
        &self,
        workflow_id: &str,
        run_id: &str,
        signing_key: Option<&str>,
    ) -> Result<Value> {
        let path = format!(
            "/workflows/{}/runs/{}/history/export?schema={}&schema_version=1",
            path_segment("workflow_id", workflow_id)?,
            path_segment("run_id", run_id)?,
            portable_history::SCHEMA,
        );
        let envelope: Value = self
            .request_json(
                reqwest::Method::GET,
                &path,
                RequestProtocol::ControlPlane,
                Option::<&Value>::None,
            )
            .await?;
        portable_history::verified_envelope(&envelope, signing_key)?;
        Ok(envelope)
    }
}

fn validate_export_payloads(export: &Value, fallback_codec: &str) -> Result<()> {
    let export_codec = match export.get("payloads") {
        Some(payloads) => declared_payload_codec(payloads, "codec")?,
        None => None,
    }
    .unwrap_or(fallback_codec);
    validate_payload_codec(export_codec)?;

    if let Some(events) = export.get("history_events").and_then(Value::as_array) {
        for event in events {
            let event_type = event
                .get("event_type")
                .or_else(|| event.get("type"))
                .and_then(Value::as_str)
                .unwrap_or_default();
            if let Some(payload) = event.get("payload") {
                validate_history_payloads(event_type, payload, export_codec)?;
            }
        }
    }
    for activity in export
        .get("activities")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let codec = declared_payload_codec(activity, "payload_codec")?.unwrap_or(export_codec);
        validate_payload_codec(codec)?;
        validate_optional_inbound_payload(activity.get("arguments"), codec)?;
        validate_optional_inbound_payload(activity.get("result"), codec)?;
    }
    Ok(())
}

fn enrich_from_export(task: &mut QueryTask, export: &Value) -> Result<()> {
    let signals = export
        .get("signals")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let activities = export
        .get("activities")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let export_codec = export
        .get("payloads")
        .and_then(|payloads| payloads.get("codec"))
        .and_then(Value::as_str)
        .unwrap_or(&task.payload_codec)
        .to_string();
    let mut signal_name_offsets: HashMap<String, usize> = HashMap::new();

    for event in &mut task.history_events {
        if event.event_type == "ActivityCompleted" {
            let sequence = event
                .payload
                .get("sequence")
                .or_else(|| event.payload.get("workflow_sequence"))
                .and_then(value_as_u64);
            let Some(activity) = sequence.and_then(|sequence| {
                activities.iter().find(|activity| {
                    activity.get("sequence").and_then(value_as_u64) == Some(sequence)
                })
            }) else {
                continue;
            };
            let Some(payload) = event.payload.as_object_mut() else {
                continue;
            };
            if missing_payload(payload.get("result")) {
                if let Some(result) = activity
                    .get("result")
                    .filter(|value| !missing_payload(Some(value)))
                {
                    payload.insert("result".to_string(), result.clone());
                }
            }
            for field in ["payload_codec", "activity_type"] {
                if payload
                    .get(field)
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .is_empty()
                {
                    if let Some(value) = activity.get(field) {
                        payload.insert(field.to_string(), value.clone());
                    }
                }
            }
            continue;
        }

        if event.event_type != "SignalReceived" && event.event_type != "SignalApplied" {
            continue;
        }
        let signal_id = event.payload.get("signal_id").and_then(Value::as_str);
        let command_id = event
            .payload
            .get("workflow_command_id")
            .or_else(|| event.raw.get("workflow_command_id"))
            .and_then(Value::as_str);
        let signal_name = event
            .payload
            .get("signal_name")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let matched = signals
            .iter()
            .find(|signal| {
                signal_id.is_some() && signal.get("id").and_then(Value::as_str) == signal_id
            })
            .or_else(|| {
                signals.iter().find(|signal| {
                    command_id.is_some()
                        && signal.get("command_id").and_then(Value::as_str) == command_id
                })
            })
            .or_else(|| {
                let offset = signal_name_offsets.entry(signal_name.clone()).or_default();
                let signal = signals
                    .iter()
                    .filter(|signal| {
                        signal.get("name").and_then(Value::as_str) == Some(signal_name.as_str())
                    })
                    .nth(*offset);
                if signal.is_some() {
                    *offset += 1;
                }
                signal
            });
        let Some(signal) = matched else {
            continue;
        };
        let signal_codec = signal
            .get("payload_codec")
            .and_then(Value::as_str)
            .unwrap_or(&export_codec);
        let Some(payload) = event.payload.as_object_mut() else {
            continue;
        };
        if missing_payload(payload.get("arguments")) {
            if let Some(arguments) = signal
                .get("arguments")
                .filter(|value| !missing_payload(Some(value)))
            {
                let envelope = match arguments {
                    Value::String(blob) => json!({"codec": signal_codec, "blob": blob}),
                    other => other.clone(),
                };
                payload.insert("arguments".to_string(), envelope);
            }
        }
        if payload
            .get("payload_codec")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .is_empty()
        {
            payload.insert("payload_codec".to_string(), json!(signal_codec));
        }
    }

    Ok(())
}

fn missing_payload(value: Option<&Value>) -> bool {
    match value {
        None | Some(Value::Null) => true,
        Some(Value::String(value)) => value.is_empty(),
        Some(_) => false,
    }
}
