//! Where Avro JSON is sent, and what an opted-in client remembers.
//!
//! The route table follows the Server contract `avro-json-ingress.md`. Each
//! route converts only its listed members, under its own discovery member:
//!
//! - keyed current-run signal: `input` (`avro_json_signal_input_v1`);
//! - keyed selected-run signal: `input`
//!   (`avro_json_selected_run_signal_input_v1`);
//! - signal-with-start: `signal_input` only
//!   (`avro_json_signal_with_start_input_v1`);
//! - keyed update, either route: `input` (`avro_json_update_input_v1`);
//! - keyed message-stream append: `input`
//!   (`avro_json_message_stream_input_v1`);
//! - activity complete, fail and heartbeat: `result`, `failure.details` and
//!   `details` (`avro_json_activity_worker_input_v1`);
//! - workflow-task complete and cancellation-scope checkpoint, activity
//!   continuation complete and query-task complete: each command's payload
//!   members, the continuation `result` and the query `result_envelope`
//!   (`avro_json_workflow_worker_input_v1`).
//!
//! Start input, query arguments, run-scoped stream items and schedules have
//! no Server gate and always stay binary.

use super::convert_envelope;
use crate::{Client, RequestProtocol};
use serde_json::Value;
use std::collections::{BTreeSet, HashMap};
use std::sync::Mutex;
use std::time::Duration;
use tokio::time::Instant;

pub(crate) const SIGNAL_INPUT: &str = "avro_json_signal_input_v1";
pub(crate) const SELECTED_RUN_SIGNAL_INPUT: &str = "avro_json_selected_run_signal_input_v1";
pub(crate) const SIGNAL_WITH_START_INPUT: &str = "avro_json_signal_with_start_input_v1";
pub(crate) const UPDATE_INPUT: &str = "avro_json_update_input_v1";
pub(crate) const MESSAGE_STREAM_INPUT: &str = "avro_json_message_stream_input_v1";
pub(crate) const ACTIVITY_WORKER_INPUT: &str = "avro_json_activity_worker_input_v1";
pub(crate) const WORKFLOW_WORKER_INPUT: &str = "avro_json_workflow_worker_input_v1";
/// The registration flag and descriptor for Avro JSON workflow-task
/// responses, version 1.
pub(crate) const WORKFLOW_TASK_RESPONSES: &str = "avro_json_workflow_task_responses_v1";
/// The same projection, version 2 (server#1794): maps arrive in their stored
/// order and Avro JSON input keeps member order.
pub(crate) const WORKFLOW_TASK_RESPONSES_V2: &str = "avro_json_workflow_task_responses_v2";
/// The registration flag and descriptor for Avro JSON arguments on
/// provisional activity polls, version 1.
pub(crate) const ACTIVITY_ARGUMENTS: &str = "avro_json_activity_arguments_v1";
/// The same projection, version 2 (server#1794).
pub(crate) const ACTIVITY_ARGUMENTS_V2: &str = "avro_json_activity_arguments_v2";
/// The discovery member a request was converted under, and its binary body.
pub(crate) type BinaryResend = (&'static str, Vec<u8>);

/// Provisional activity delivery, which Avro JSON activity arguments need.
const PROVISIONAL_DELIVERY: &str = crate::activity_delivery::CAPABILITY;

/// How long discovery read for Avro JSON is trusted.
pub(crate) const DISCOVERY_TTL: Duration = Duration::from_secs(60);
/// The Server's default `DW_MAX_PAYLOAD_BYTES`, used until discovery names one.
const DEFAULT_PAYLOAD_LIMIT: usize = 2 * 1024 * 1024;

/// Payload members of each workflow command type (workflow-worker admission
/// version 1).
fn command_members(command_type: &str) -> &'static [&'static str] {
    match command_type {
        "complete_workflow" | "complete_update" | "record_side_effect" => &["result"],
        "schedule_activity" | "start_child_workflow" | "continue_as_new" => &["arguments"],
        "signal_external_workflow" => &["arguments"],
        "record_local_activity" => &["arguments", "result"],
        "start_service_operation" => &["request_payload"],
        "upsert_memo" => &["entries"],
        _ => &[],
    }
}

/// The discovery member that gates a request and the JSON pointers of the
/// payloads it converts.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Route {
    pub(crate) member: &'static str,
    pub(crate) slots: Vec<String>,
    /// The whole body is bounded by the workflow-task completion limit.
    pub(crate) completion: bool,
}

impl Route {
    fn new(member: &'static str, slots: &[&str]) -> Self {
        Self {
            member,
            slots: slots.iter().map(|slot| (*slot).to_owned()).collect(),
            completion: false,
        }
    }
}

fn segments(path: &str) -> Option<Vec<&str>> {
    let segments: Vec<&str> = path.strip_prefix('/')?.split('/').collect();
    segments
        .iter()
        .all(|segment| !segment.is_empty())
        .then_some(segments)
}

/// A signal or update converts only with a request key, and a stream append
/// only with a message key, so a retry in either encoding returns the
/// original receipt.
fn keyed(body: &Value, key: &str, route: Route) -> Option<Route> {
    body.get(key)
        .and_then(Value::as_str)
        .is_some_and(|key| !key.is_empty())
        .then_some(route)
}

fn command_slots(commands: Option<&Value>, prefix: &str) -> Vec<String> {
    let Some(commands) = commands.and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut slots = Vec::new();
    for (index, command) in commands.iter().enumerate() {
        let Some(command_type) = command.get("type").and_then(Value::as_str) else {
            continue;
        };
        for member in command_members(command_type) {
            slots.push(format!("{prefix}/{index}/{member}"));
        }
    }
    slots
}

/// The Avro JSON route of a request, or `None` when it stays binary.
pub(crate) fn route(method: &reqwest::Method, path: &str, body: &Value) -> Option<Route> {
    if *method != reqwest::Method::POST || !body.is_object() {
        return None;
    }
    let route = match segments(path)?.as_slice() {
        ["workflows", _, "signal", _] => {
            keyed(body, "request_id", Route::new(SIGNAL_INPUT, &["/input"]))?
        }
        ["workflows", _, "runs", _, "signal", _] => keyed(
            body,
            "request_id",
            Route::new(SELECTED_RUN_SIGNAL_INPUT, &["/input"]),
        )?,
        ["workflows", _, "signal-with-start", _] => keyed(
            body,
            "request_id",
            Route::new(SIGNAL_WITH_START_INPUT, &["/signal_input"]),
        )?,
        ["workflows", _, "update", _] | ["workflows", _, "runs", _, "update", _] => {
            keyed(body, "request_id", Route::new(UPDATE_INPUT, &["/input"]))?
        }
        ["workflows", _, "message-streams", _, "messages"] => keyed(
            body,
            "message_id",
            Route::new(MESSAGE_STREAM_INPUT, &["/input"]),
        )?,
        ["worker", "activity-tasks", _, "complete"] => {
            Route::new(ACTIVITY_WORKER_INPUT, &["/result"])
        }
        ["worker", "activity-tasks", _, "fail"] => {
            Route::new(ACTIVITY_WORKER_INPUT, &["/failure/details"])
        }
        ["worker", "activity-tasks", _, "heartbeat"] => {
            Route::new(ACTIVITY_WORKER_INPUT, &["/details"])
        }
        ["worker", "workflow-tasks", _, "complete"]
        | ["worker", "workflow-tasks", _, "cancellation-scopes", "checkpoint"] => Route {
            member: WORKFLOW_WORKER_INPUT,
            slots: command_slots(body.get("commands"), "/commands"),
            completion: true,
        },
        ["worker", "activity-tasks", _, "continuation", "complete"] => {
            let mut slots = vec!["/result".to_owned()];
            slots.extend(command_slots(
                body.pointer("/continuation/commands"),
                "/continuation/commands",
            ));
            Route {
                member: WORKFLOW_WORKER_INPUT,
                slots,
                completion: false,
            }
        }
        ["worker", "query-tasks", _, "complete"] => {
            Route::new(WORKFLOW_WORKER_INPUT, &["/result_envelope"])
        }
        _ => return None,
    };
    (!route.slots.is_empty()).then_some(route)
}

/// A body with each convertible payload of `route` as Avro JSON, and how
/// many were converted. Only exact inline `{"codec":"avro","blob":…}`
/// envelopes of one canonical plain Value within the Server's bounds are
/// converted; protected frames, external references and bare strings keep
/// their form.
pub(crate) fn convert(body: &Value, route: &Route, payload_limit: usize) -> (Value, usize) {
    let mut converted = body.clone();
    let mut count = 0;
    for slot in &route.slots {
        let Some(payload) = converted.pointer_mut(slot) else {
            continue;
        };
        if let Some(envelope) = convert_envelope(payload, payload_limit) {
            *payload = envelope;
            count += 1;
        }
    }
    (converted, count)
}

/// Whether a converted request is sent instead of its binary form.
///
/// Avro JSON is larger than base64 for most values. A converted body may
/// pass `budget` only where its binary form already did, and it must read
/// back as JSON within serde_json's nesting limit, as every request body
/// does for the SDK's own request checks.
pub(crate) fn accept(binary: &[u8], converted: &[u8], budget: usize) -> bool {
    (converted.len() <= budget || converted.len() <= binary.len())
        && serde_json::from_slice::<Value>(converted).is_ok()
}

/// Whether a refusal means the answering instance has the member's switch
/// off. Native answers `422` with reason `unsupported_payload_codec` on the
/// activity-task and query-task routes, and `422 validation_failed` whose
/// message or errors start with `unsupported_payload_codec` on the others.
/// Either way it wrote nothing, so a binary resend is the first write.
pub(crate) fn refused_codec(status: reqwest::StatusCode, body: &[u8]) -> bool {
    if status != reqwest::StatusCode::UNPROCESSABLE_ENTITY {
        return false;
    }
    let Ok(body) = serde_json::from_slice::<Value>(body) else {
        return false;
    };
    let reason = body
        .get("reason")
        .and_then(Value::as_str)
        .or_else(|| body.get("code").and_then(Value::as_str));
    match reason {
        Some("unsupported_payload_codec") => return true,
        Some("validation_failed") => {}
        _ => return false,
    }
    let mut messages = vec![body.get("message")];
    for key in ["errors", "validation_errors"] {
        if let Some(errors) = body.get(key).and_then(Value::as_object) {
            for value in errors.values() {
                match value.as_array() {
                    Some(list) => messages.extend(list.iter().map(Some)),
                    None => messages.push(Some(value)),
                }
            }
        }
    }
    messages.into_iter().flatten().any(|message| {
        message
            .as_str()
            .is_some_and(|message| message.starts_with("unsupported_payload_codec"))
    })
}

/// The descriptor version the SDK reads for a discovery member: 2 for the
/// version 2 response descriptors, 1 for every other member.
fn member_version(member: &str) -> u64 {
    match member {
        WORKFLOW_TASK_RESPONSES_V2 | ACTIVITY_ARGUMENTS_V2 => 2,
        _ => 1,
    }
}

/// Whether a discovery member's descriptor is exactly
/// `{"supported": true, "version": N}` for the member's own version.
/// Anything else means binary.
pub(crate) fn advertised(member: &str, descriptor: Option<&Value>) -> bool {
    let expected = member_version(member);
    descriptor.and_then(Value::as_object).is_some_and(|fields| {
        fields.get("supported") == Some(&Value::Bool(true))
            && fields
                .get("version")
                .is_some_and(|version| version.as_u64() == Some(expected) && !version.is_f64())
    })
}

/// The flag of a projection to list: version 2 where its descriptor is
/// advertised, else version 1 where that one is.
///
/// Falling back to version 1 is safe for this SDK. A Server that advertises
/// only version 1 (up to Native 3.56.0) sorts the maps of Avro JSON input,
/// but this SDK sends Avro JSON only for its canonical frames, whose maps
/// are already sorted, and reads every map as a `BTreeMap`. Sorting changes
/// neither the bytes it stores nor the values it reads.
fn preferred_flag(
    advertised: impl Fn(&str) -> bool,
    v2: &'static str,
    v1: &'static str,
) -> Option<&'static str> {
    [v2, v1].into_iter().find(|flag| advertised(flag))
}

/// The registration a Server confirmed for Avro JSON answers.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Grant {
    token: String,
    workflow_task_responses: bool,
    activity_arguments: bool,
}

#[derive(Default)]
struct Inner {
    /// When discovery was last read; `None` before the first read.
    read_at: Option<Instant>,
    ingress: BTreeSet<String>,
    worker: BTreeSet<String>,
    /// Members a Server refused since the last discovery read.
    unavailable: BTreeSet<&'static str>,
    payload_limit: usize,
    completion_limit: usize,
    grants: HashMap<String, Grant>,
}

/// What an opted-in client knows about Avro JSON. Every clone of the client
/// shares it.
#[derive(Default)]
pub(crate) struct State(Mutex<Inner>);

impl State {
    fn inner(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Whether discovery needs another read.
    pub(crate) fn stale(&self) -> bool {
        self.inner()
            .read_at
            .is_none_or(|read_at| read_at.elapsed() >= DISCOVERY_TTL)
    }

    /// Store a `GET /api/cluster/info` answer, or an empty one after a failed
    /// read, and make every refused member available again.
    pub(crate) fn observe(&self, discovery: &Value) {
        let members = |capabilities: Option<&Value>| {
            capabilities
                .and_then(Value::as_object)
                .map(|capabilities| {
                    capabilities
                        .iter()
                        .filter(|(member, descriptor)| advertised(member, Some(descriptor)))
                        .map(|(member, _)| member.clone())
                        .collect()
                })
                .unwrap_or_default()
        };
        let limit = |name: &str| {
            discovery
                .pointer(&format!("/limits/{name}"))
                .and_then(Value::as_u64)
                .and_then(|limit| usize::try_from(limit).ok())
                .filter(|limit| *limit > 0)
        };
        let payload_limit = limit("max_payload_bytes").unwrap_or(DEFAULT_PAYLOAD_LIMIT);
        let mut inner = self.inner();
        inner.read_at = Some(Instant::now());
        inner.ingress = members(discovery.get("capabilities"));
        inner.worker = members(discovery.pointer("/worker_protocol/server_capabilities"));
        inner.unavailable.clear();
        inner.payload_limit = payload_limit;
        inner.completion_limit =
            limit("max_workflow_task_completion_bytes").unwrap_or(payload_limit);
    }

    /// The payload limit and the body budget when `route`'s member is
    /// advertised and no Server refused it since the last discovery read.
    pub(super) fn available(&self, route: &Route) -> Option<(usize, usize)> {
        let inner = self.inner();
        (inner.ingress.contains(route.member) && !inner.unavailable.contains(route.member)).then(
            || {
                let budget = if route.completion {
                    inner.completion_limit
                } else {
                    inner.payload_limit
                };
                (inner.payload_limit, budget)
            },
        )
    }

    /// Move the last discovery read `by` into the past.
    #[cfg(test)]
    pub(crate) fn backdate(&self, by: Duration) {
        let mut inner = self.inner();
        inner.read_at = inner.read_at.and_then(|read_at| read_at.checked_sub(by));
    }

    /// Keep `member` binary until the next discovery read.
    pub(crate) fn refuse(&self, member: &'static str) {
        self.inner().unavailable.insert(member);
    }

    /// Whether discovery advertised a worker descriptor.
    pub(crate) fn worker_advertised(&self, descriptor: &str) -> bool {
        self.inner().worker.contains(descriptor)
    }

    /// Keep the registration token of `worker_id` when its registration
    /// listed an Avro JSON flag and the acknowledgement confirmed it, and
    /// forget any older one otherwise.
    pub(crate) fn remember_registration(&self, worker_id: &str, flags: &[String], ack: &Value) {
        let confirmed = |flag: &str| {
            flags.iter().any(|listed| listed == flag)
                && advertised(
                    flag,
                    ack.pointer("/server_capabilities")
                        .and_then(|c| c.get(flag)),
                )
                && ack
                    .get("capabilities")
                    .and_then(Value::as_array)
                    .is_none_or(|accepted| accepted.iter().any(|accepted| accepted == flag))
        };
        let token = ack
            .get("registration_token")
            .and_then(Value::as_str)
            .filter(|token| {
                token.len() == 32
                    && token
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            })
            .filter(|_| {
                ack.get("registered") == Some(&Value::Bool(true))
                    && ack.get("worker_id").and_then(Value::as_str) == Some(worker_id)
            });
        let grant = token.map(|token| Grant {
            token: token.to_owned(),
            // Either version of a flag grants the same projection.
            workflow_task_responses: confirmed(WORKFLOW_TASK_RESPONSES_V2)
                || confirmed(WORKFLOW_TASK_RESPONSES),
            // Avro JSON arguments ride only on provisional delivery.
            activity_arguments: (confirmed(ACTIVITY_ARGUMENTS_V2) || confirmed(ACTIVITY_ARGUMENTS))
                && confirmed(PROVISIONAL_DELIVERY),
        });
        let mut inner = self.inner();
        match grant.filter(|grant| grant.workflow_task_responses || grant.activity_arguments) {
            Some(grant) => {
                inner.grants.insert(worker_id.to_owned(), grant);
            }
            None => {
                inner.grants.remove(worker_id);
            }
        }
    }

    /// Forget `worker_id`'s registration after it deregistered.
    pub(crate) fn forget_registration(&self, worker_id: &str) {
        self.inner().grants.remove(worker_id);
    }

    /// The registration token a request carries so its answer may hold Avro
    /// JSON payloads, if any.
    ///
    /// Workflow-task responses list the workflow-task, query-task and
    /// update-validation polls, `workflow-tasks/{id}/history|complete` and
    /// `activity-tasks/{id}/complete|continuation/complete|continuation/history`.
    /// Activity arguments list the activity poll. The registration is named
    /// by the request's `worker_id`, or else its `lease_owner`.
    pub(super) fn token(
        &self,
        method: &reqwest::Method,
        path: &str,
        body: &Value,
    ) -> Option<String> {
        if *method != reqwest::Method::POST {
            return None;
        }
        let activity_poll = path == "/worker/activity-tasks/poll";
        let responses = matches!(
            segments(path)?.as_slice(),
            [
                "worker",
                "workflow-tasks" | "query-tasks" | "update-validation-tasks",
                "poll"
            ] | ["worker", "workflow-tasks", _, "history" | "complete"]
                | ["worker", "activity-tasks", _, "complete"]
                | [
                    "worker",
                    "activity-tasks",
                    _,
                    "continuation",
                    "complete" | "history"
                ]
        );
        if !responses && !activity_poll {
            return None;
        }
        let owner = body
            .get("worker_id")
            .or_else(|| body.get("lease_owner"))
            .and_then(Value::as_str)?;
        let inner = self.inner();
        let grant = inner.grants.get(owner)?;
        ((responses && grant.workflow_task_responses)
            || (activity_poll && grant.activity_arguments))
            .then(|| grant.token.clone())
    }
}

impl Client {
    /// Read discovery for Avro JSON when the cached copy is missing or older
    /// than [`DISCOVERY_TTL`]. A successful read is stored where every
    /// `GET /cluster/info` answer is observed. A failed read is remembered as
    /// advertising nothing until the next read, so requests stay binary.
    pub(crate) async fn refresh_avro_json_discovery(&self, protocol: RequestProtocol) {
        let Some(state) = self.avro_json.as_ref().filter(|state| state.stale()) else {
            return;
        };
        let protocol = match protocol {
            RequestProtocol::ControlPlane => RequestProtocol::ControlPlane,
            RequestProtocol::DefaultWorker | RequestProtocol::Worker(_) => {
                RequestProtocol::DefaultWorker
            }
        };
        let read = Box::pin(self.request_json_unresolved_with_timeout::<Value, Value>(
            reqwest::Method::GET,
            "/cluster/info",
            protocol,
            None,
            Duration::from_secs(10),
        ))
        .await;
        if read.is_err() {
            state.observe(&Value::Null);
        }
    }

    /// Store a discovery answer read anywhere in the client, so Avro JSON
    /// shares the payload policy's read instead of making its own.
    pub(crate) fn observe_avro_json_discovery(&self, discovery: &Value) {
        if let Some(state) = &self.avro_json {
            state.observe(discovery);
        }
    }

    /// The registration flags an opted-in worker lists: Avro JSON
    /// workflow-task responses when it runs workflows, and Avro JSON activity
    /// arguments when it runs activities and discovery also offers
    /// provisional delivery. Each is listed once, as version 2 where
    /// discovery advertises that descriptor and otherwise as version 1 where
    /// that one is advertised (see [`preferred_flag`]).
    pub(crate) async fn avro_json_registration_flags(
        &self,
        workflows: bool,
        provisional_activities: bool,
    ) -> Vec<String> {
        if self.avro_json.is_none()
            || self.protection_enabled()
            || !(workflows || provisional_activities)
        {
            return Vec::new();
        }
        self.refresh_avro_json_discovery(RequestProtocol::DefaultWorker)
            .await;
        let Some(state) = self.avro_json.as_ref() else {
            return Vec::new();
        };
        let advertised = |flag: &str| state.worker_advertised(flag);
        let responses = workflows
            .then(|| {
                preferred_flag(
                    advertised,
                    WORKFLOW_TASK_RESPONSES_V2,
                    WORKFLOW_TASK_RESPONSES,
                )
            })
            .flatten();
        let arguments = (provisional_activities && advertised(PROVISIONAL_DELIVERY))
            .then(|| preferred_flag(advertised, ACTIVITY_ARGUMENTS_V2, ACTIVITY_ARGUMENTS))
            .flatten();
        [responses, arguments]
            .into_iter()
            .flatten()
            .map(str::to_owned)
            .collect()
    }

    pub(crate) fn remember_avro_json_registration(
        &self,
        worker_id: &str,
        flags: &[String],
        ack: &Value,
    ) {
        if let Some(state) = &self.avro_json {
            state.remember_registration(worker_id, flags, ack);
        }
    }

    pub(crate) fn forget_avro_json_registration(&self, worker_id: &str) {
        if let Some(state) = &self.avro_json {
            state.forget_registration(worker_id);
        }
    }

    /// Add the Avro JSON registration's token to a request that does not
    /// already carry one.
    pub(crate) fn attach_avro_json_token(
        &self,
        method: &reqwest::Method,
        path: &str,
        body: &mut Value,
    ) {
        let Some(state) = &self.avro_json else {
            return;
        };
        if body.get("registration_token").is_some() {
            return;
        }
        if let Some(token) = state.token(method, path, body) {
            body["registration_token"] = Value::String(token);
        }
    }

    /// The body to send and, when it is the converted one, the discovery
    /// member and binary body kept for one resend. Kept out of the request
    /// loop so its temporaries do not enlarge every request's stack frame.
    #[inline(never)]
    pub(crate) fn encode_avro_json_request(
        &self,
        report: Option<&mut crate::failure_reporting::Prepared>,
        body: &mut Value,
        converted: Option<(&'static str, Value, usize)>,
        path: &str,
        protocol: RequestProtocol,
    ) -> crate::Result<(Vec<u8>, Option<BinaryResend>)> {
        let (binary, converted) = match report {
            Some(report) => {
                let limit = self.known_request_limit(path, protocol);
                let binary = report.encode(body, limit)?;
                let converted = converted.and_then(|(member, mut converted, budget)| {
                    Some((member, report.encode(&mut converted, limit).ok()?, budget))
                });
                (binary, converted)
            }
            None => (
                serde_json::to_vec(body)?,
                converted.and_then(|(member, converted, budget)| {
                    Some((member, serde_json::to_vec(&converted).ok()?, budget))
                }),
            ),
        };
        Ok(
            match converted.filter(|(_, converted, budget)| accept(&binary, converted, *budget)) {
                Some((member, converted, _)) => (converted, Some((member, binary))),
                None => (binary, None),
            },
        )
    }

    /// The binary body to resend when the Server refused a converted
    /// request's codec: the instance that answered has the member's switch
    /// off and wrote nothing. The member stays binary until the next
    /// discovery read.
    #[inline(never)]
    pub(crate) fn avro_json_resend(
        &self,
        path: &str,
        status: reqwest::StatusCode,
        answer: &[u8],
        sent: &mut Option<BinaryResend>,
    ) -> Option<Vec<u8>> {
        let (member, binary) = sent.take_if(|_| refused_codec(status, answer))?;
        tracing::warn!(
            target: "durable_workflow::avro_json",
            path,
            member,
            "the Server refused Avro JSON; resending the request once in binary"
        );
        if let Some(state) = &self.avro_json {
            state.refuse(member);
        }
        Some(binary)
    }

    /// A successful answer as the rest of the SDK reads it: every Avro JSON
    /// payload becomes the canonical binary envelope. A discovery answer is
    /// stored instead.
    #[inline(never)]
    pub(crate) fn read_avro_json_answer(
        &self,
        method: &reqwest::Method,
        path: &str,
        bytes: Vec<u8>,
    ) -> crate::Result<Vec<u8>> {
        if self.avro_json.is_none() {
            return Ok(bytes);
        }
        if *method == reqwest::Method::GET && path == "/cluster/info" {
            if let Ok(discovery) = serde_json::from_slice::<Value>(&bytes) {
                self.observe_avro_json_discovery(&discovery);
            }
            return Ok(bytes);
        }
        Ok(super::normalize_answer(&bytes)?.unwrap_or(bytes))
    }

    /// The converted body of a request on an advertised route, its member
    /// and its byte budget, or `None` to send the binary body.
    pub(crate) async fn avro_json_request(
        &self,
        method: &reqwest::Method,
        path: &str,
        protocol: RequestProtocol,
        body: &Value,
    ) -> Option<(&'static str, Value, usize)> {
        self.avro_json.as_ref()?;
        let route = route(method, path, body)?;
        self.refresh_avro_json_discovery(protocol).await;
        let (payload_limit, budget) = self.avro_json.as_ref()?.available(&route)?;
        let (converted, count) = convert(body, &route, payload_limit);
        (count > 0).then_some((route.member, converted, budget))
    }
}
