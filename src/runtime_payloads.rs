use super::*;

pub(super) const SCHEMA: &str = "durable-workflow.v2.runtime-external-payload-reference.v1";
pub(super) type VerifiedPayloads = HashMap<Reference, String>;

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq, Hash)]
#[serde(deny_unknown_fields)]
pub(super) struct Reference {
    schema: String,
    codec: String,
    reference_id: String,
    pub(super) size_bytes: usize,
    pub(super) sha256: String,
}

fn invalid_reference() -> Error {
    Error::Codec("external_payload_unsupported: invalid runtime payload reference".to_owned())
}

fn oversized() -> Error {
    Error::Codec(
        "external_payload_oversized: runtime payload exceeds the response byte limit".to_owned(),
    )
}

const INTEGRITY_MISMATCH: &str =
    "external_payload_integrity_mismatch: runtime payload differs from its reference";

fn integrity_mismatch(sequence: Option<u64>, integrity: ExternalPayloadIntegrityFailure) -> Error {
    match sequence {
        Some(sequence) => Error::RecordedExternalPayloadFault {
            sequence,
            integrity,
        },
        None => Error::Codec(INTEGRITY_MISMATCH.to_owned()),
    }
}

fn native_integrity_refusal(status: reqwest::StatusCode, body: &str) -> bool {
    status == reqwest::StatusCode::UNPROCESSABLE_ENTITY
        && serde_json::from_str::<Value>(body).is_ok_and(|value| {
            value["schema"] == "durable-workflow.v2.runtime-external-payload-error.v1"
                && value["reason"] == "external_payload_integrity_mismatch"
        })
}

/// Whether the stored object is missing or damaged. Another attempt won't help.
fn lost(error: &Error) -> bool {
    match error {
        Error::RecordedExternalPayloadFault { .. } => true,
        Error::Codec(message) => message == INTEGRITY_MISMATCH,
        Error::Http { status, .. } => matches!(status.as_u16(), 404 | 410 | 422),
        _ => false,
    }
}

impl Reference {
    pub(super) fn parse(envelope: &Value) -> Result<Option<Self>> {
        let Some(raw) = envelope.get("external_payload") else {
            return Ok(None);
        };
        if envelope.as_object().map(|value| value.len()) != Some(2) || envelope["codec"] != "avro" {
            return Err(invalid_reference());
        }
        let reference: Self =
            serde_json::from_value(raw.clone()).map_err(|_| invalid_reference())?;
        let id = reference
            .reference_id
            .strip_prefix("ep_")
            .ok_or_else(invalid_reference)?;
        if reference.schema != SCHEMA
            || reference.codec != DEFAULT_CODEC
            || id.len() != 26
            || !id
                .bytes()
                .all(|c| b"0123456789ABCDEFGHJKMNPQRSTVWXYZ".contains(&c))
            || reference.sha256.len() != 64
            || !reference
                .sha256
                .bytes()
                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
        {
            return Err(invalid_reference());
        }
        Ok(Some(reference))
    }
}

impl Client {
    pub(super) async fn resolve_runtime_payloads(
        &self,
        response: &mut Value,
        path: &str,
        protocol: RequestProtocol,
    ) -> Result<()> {
        self.resolve_runtime_payloads_with_cache(
            response,
            path,
            protocol,
            &mut VerifiedPayloads::new(),
        )
        .await
    }

    pub(super) async fn resolve_runtime_payloads_with_cache(
        &self,
        response: &mut Value,
        path: &str,
        protocol: RequestProtocol,
        fetched: &mut VerifiedPayloads,
    ) -> Result<()> {
        let mut used = std::collections::HashSet::new();
        let mut remaining = self.max_external_payload_bytes;
        let workflow_history =
            self.worker_storage_admission.is_some() && path.starts_with("/worker/workflow-tasks/");
        let worker = !matches!(protocol, RequestProtocol::ControlPlane);
        for path in envelope_paths(path, protocol) {
            let mut envelopes = Vec::new();
            let within_history = workflow_history && path.contains(&"history_events");
            let slot = Slot {
                within_history,
                sequence: None,
                signal: worker && path.contains(&"signals"),
            };
            at(response, &path, slot, &mut envelopes);
            for (envelope, slot) in envelopes {
                let Some(reference) = Reference::parse(envelope)? else {
                    continue;
                };
                if used.insert(reference.clone()) {
                    if reference.size_bytes > remaining {
                        return Err(oversized());
                    }
                    remaining -= reference.size_bytes;
                }
                let blob = if let Some(blob) = fetched.get(&reference) {
                    blob.clone()
                } else {
                    let blob = match self
                        .fetch_runtime_payload(&reference, protocol, slot.sequence)
                        .await
                    {
                        // It stops only a workflow that reads the signal.
                        Err(error) if worker && slot.signal && lost(&error) => continue,
                        blob => blob?,
                    };
                    // A claim can reuse verified immutable bytes during canonical
                    // refresh. Retention stays bounded; response limits still count hits.
                    if fetched.values().map(String::len).sum::<usize>()
                        > self.max_external_payload_bytes.saturating_sub(blob.len())
                    {
                        fetched.clear();
                    }
                    fetched.insert(reference, blob.clone());
                    blob
                };
                // Resolve once per response, not in deterministic workflow code or a global cache.
                *envelope = json!({"codec": DEFAULT_CODEC, "blob": blob});
            }
        }
        Ok(())
    }

    pub(super) async fn fetch_runtime_payload(
        &self,
        reference: &Reference,
        protocol: RequestProtocol,
        history_sequence: Option<u64>,
    ) -> Result<String> {
        // Only opaque IDs enter the URL; provider URIs and redirects are never followed.
        let mut request = self
            .http
            .get(format!(
                "{}/api/external-payloads/v1/{}",
                self.base_url, reference.reference_id
            ))
            .header(reqwest::header::ACCEPT, "application/octet-stream")
            .header("X-Namespace", &self.namespace)
            .header("X-Durable-Workflow-Payload-Codec", DEFAULT_CODEC)
            .header("X-Durable-Workflow-Payload-Size", reference.size_bytes)
            .header("X-Durable-Workflow-Payload-SHA256", &reference.sha256);
        match protocol {
            RequestProtocol::DefaultWorker => {
                request = request.header(
                    "X-Durable-Workflow-Protocol-Version",
                    WORKER_PROTOCOL_VERSION,
                )
            }
            RequestProtocol::Worker(version) => {
                request = request.header("X-Durable-Workflow-Protocol-Version", version)
            }
            RequestProtocol::ControlPlane => {
                request = request.header(
                    "X-Durable-Workflow-Control-Plane-Version",
                    CONTROL_PLANE_VERSION,
                )
            }
        }
        if let Some(token) = self.auth_token(protocol)? {
            request = request.bearer_auth(token);
        }
        let mut response = request.send().await.map_err(TransportError::error)?;
        let status = response.status();
        let limit = if status.is_success() {
            reference.size_bytes
        } else {
            64 * 1024
        };
        if response
            .content_length()
            .is_some_and(|length| length > limit as u64)
        {
            return Err(oversized());
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(TransportError::error)? {
            if chunk.len() > limit.saturating_sub(bytes.len()) {
                return Err(oversized());
            }
            bytes.extend_from_slice(&chunk);
        }
        if !status.is_success() {
            let body = String::from_utf8_lossy(&bytes).into_owned();
            if history_sequence.is_some() && native_integrity_refusal(status, &body) {
                return Err(integrity_mismatch(
                    history_sequence,
                    ExternalPayloadIntegrityFailure::NativeRefusal,
                ));
            }
            return Err(Error::Http { status, body });
        }
        if bytes.len() != reference.size_bytes {
            return Err(integrity_mismatch(
                history_sequence,
                ExternalPayloadIntegrityFailure::LengthMismatch,
            ));
        }
        if format!("{:x}", Sha256::digest(&bytes)) != reference.sha256 {
            return Err(integrity_mismatch(
                history_sequence,
                ExternalPayloadIntegrityFailure::Sha256Mismatch,
            ));
        }
        String::from_utf8(bytes).map_err(|_| {
            integrity_mismatch(
                history_sequence,
                ExternalPayloadIntegrityFailure::InvalidUtf8,
            )
        })
    }
}

// These paths mirror Server's runtime payload transport. Do not recurse through
// arbitrary application maps: a business field named external_payload is not a reference.
pub(super) fn has_unresolved_payload(
    response: &Value,
    path: &str,
    protocol: RequestProtocol,
) -> bool {
    fn contains(value: &Value, path: &[&str]) -> bool {
        match path.split_first() {
            None => value.get("external_payload").is_some(),
            Some((&"*", rest)) => value.as_array().is_some_and(|items| {
                items
                    .iter()
                    .any(|item| applies_to_history_slot(item, rest) && contains(item, rest))
            }),
            Some((field, rest)) => value.get(*field).is_some_and(|value| contains(value, rest)),
        }
    }
    envelope_paths(path, protocol)
        .iter()
        .any(|path| contains(response, path))
}

fn envelope_paths(path: &str, protocol: RequestProtocol) -> Vec<Vec<&'static str>> {
    let path = path.split('?').next().unwrap_or(path);
    let mut paths = Vec::new();
    if matches!(
        protocol,
        RequestProtocol::DefaultWorker | RequestProtocol::Worker(_)
    ) {
        for field in [
            "arguments",
            "workflow_arguments",
            "query_arguments",
            "signal_arguments",
            "update_arguments",
        ] {
            paths.push(vec!["task", field]);
        }
        history_paths(&["task", "history_events"], &mut paths);
        history_paths(&["history_events"], &mut paths);
        export_paths(&["task", "history_export"], &mut paths);
    } else {
        for field in ["input_envelope", "output_envelope", "result_envelope"] {
            paths.push(vec![field]);
        }
        if path
            .strip_prefix("/activities/")
            .is_some_and(|id| !id.is_empty() && !id.contains('/'))
        {
            paths.push(vec!["result"]);
        }
        if path.starts_with("/schedules") {
            paths.push(vec!["action", "input"]);
            paths.push(vec!["schedules", "*", "action", "input"]);
        }
        if path.ends_with("/history") {
            history_paths(&["events"], &mut paths);
        }
        if path.ends_with("/export") {
            export_paths(&[], &mut paths);
        }
    }
    paths
}

fn history_paths(prefix: &[&'static str], paths: &mut Vec<Vec<&'static str>>) {
    for field in [
        &["arguments"][..],
        &["value"],
        &["input"],
        &["result"],
        &["output"],
        &["activity", "arguments"],
        &["activity", "result"],
        &["command", "payload"],
        &["exception", "details"],
        &["request_payload"],
        &["response_payload"],
        &["service_call", "result_envelope"],
    ] {
        paths.push([prefix, &["*", "payload"], field].concat());
    }
}

fn export_paths(prefix: &[&'static str], paths: &mut Vec<Vec<&'static str>>) {
    history_paths(&[prefix, &["history_events"]].concat(), paths);
    for field in [
        &["activities", "*", "arguments"][..],
        &["activities", "*", "result"],
        &["commands", "*", "payload"],
        &["payloads", "arguments", "data"],
        &["payloads", "output", "data"],
        &["signals", "*", "arguments"],
        &["timeline", "*", "command", "payload"],
        &["updates", "*", "arguments"],
        &["updates", "*", "result"],
    ] {
        paths.push([prefix, field].concat());
    }
}

#[derive(Clone, Copy)]
struct Slot {
    within_history: bool,
    /// The place in the history.
    sequence: Option<u64>,
    /// Whether it has the arguments of a signal.
    signal: bool,
}

fn at<'a>(
    value: &'a mut Value,
    path: &[&str],
    slot: Slot,
    output: &mut Vec<(&'a mut Value, Slot)>,
) {
    let Some((key, rest)) = path.split_first() else {
        output.push((value, slot));
        return;
    };
    if *key == "*" {
        if let Some(items) = value.as_array_mut() {
            for item in items {
                if applies_to_history_slot(item, rest) {
                    let mut slot = slot;
                    if rest.first() == Some(&"payload") {
                        let kind = item.get("event_type").or_else(|| item.get("type"));
                        let kind = kind.and_then(Value::as_str).unwrap_or_default();
                        slot.signal = unfit_signals::is_signal(kind, &item["payload"]);
                        if slot.within_history {
                            slot.sequence = item["sequence"]
                                .as_u64()
                                .filter(|sequence| (1..=i64::MAX as u64).contains(sequence));
                        }
                    }
                    at(item, rest, slot, output);
                }
            }
        }
    } else if let Some(value) = value.get_mut(*key) {
        at(value, rest, slot, output);
    }
}

fn applies_to_history_slot(entry: &Value, remaining_path: &[&str]) -> bool {
    // These generic field names are payload carriers only on signal events.
    if !matches!(remaining_path, ["payload", "value" | "input"]) {
        return true;
    }
    matches!(
        entry
            .get("event_type")
            .or_else(|| entry.get("type"))
            .and_then(Value::as_str),
        Some("SignalApplied" | "SignalReceived")
    )
}
