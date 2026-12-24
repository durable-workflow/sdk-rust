//! Server #1477: the portable v1 cause list on a remote activity failure.
//!
//! A producer sends `failure.causes` only when the Server advertises the v1
//! descriptor, and only portable [`FailureCause`] links below the reported
//! layer contribute. The top-level type, `non_retryable` flag and details are
//! unchanged by the list, so retry decisions never depend on it.

use crate::{json, Value};
use std::error::Error as StdError;
use std::sync::Mutex;

/// The flat registration capability of a workflow worker that preserves and
/// presents a retained cause list.
pub(crate) const READER_CAPABILITY: &str = "activity_failure_cause_chain_reader";
const SERVER_CAPABILITY: &str = "activity_failure_cause_chain";
const INVALID: &str = "invalid_activity_failure_causes";
const READER_UNAVAILABLE: &str = "activity_failure_causes_reader_unavailable";
pub(crate) const READER_REQUIRED: &str = "activity_failure_causes_reader_required";
/// A source chain longer than this, or a cyclic one, stops collection.
const CHAIN_LIMIT: usize = 64;

type CauseSource = Box<dyn StdError + Send + Sync>;

/// A portable, application-authored cause of a remote activity failure.
///
/// Put it in the Rust source chain below the [`crate::ActivityError`] layer
/// the activity reports, for example with
/// [`crate::ActivityError::with_source`]. Chain further causes with
/// [`Self::with_source`]. When the Server advertises the v1 cause list, the
/// worker sends each consecutive `FailureCause` link as one `{type, message}`
/// record, immediate cause first. Workflows receive them from
/// [`crate::ActivityFailure::causes`].
///
/// A cause is descriptive only. It never changes the reported type, message,
/// details or retry flag, and the retry policy's non-retryable types do not
/// match it. Rust type names, source locations and backtraces are never sent.
///
/// The worker stops the list at the first link that is not a `FailureCause`,
/// at the Server's maximum number of causes, at the first cause whose type or
/// message is empty, whitespace only, contains U+0000 or exceeds its
/// advertised UTF-8 byte limit, and before the first cause that would make the
/// compact JSON list exceed its advertised size. Strings are never trimmed or
/// truncated. An empty list is omitted.
#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct FailureCause {
    failure_type: String,
    message: String,
    #[source]
    source: Option<CauseSource>,
}

impl FailureCause {
    /// Create a cause with a stable application-defined type and a message.
    pub fn new(failure_type: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            failure_type: failure_type.into(),
            message: message.into(),
            source: None,
        }
    }

    /// Attach this cause's own cause, usually another `FailureCause`.
    pub fn with_source(mut self, source: impl Into<CauseSource>) -> Self {
        self.source = Some(source.into());
        self
    }

    /// The portable cause type.
    pub fn failure_type(&self) -> &str {
        &self.failure_type
    }

    /// The portable cause message.
    pub fn message(&self) -> &str {
        &self.message
    }
}

/// The advertised v1 bounds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Bounds {
    max_causes: usize,
    max_encoded_bytes: usize,
    max_type_bytes: usize,
    max_message_bytes: usize,
}

impl Bounds {
    /// What Native advertises.
    pub(crate) const fn native_v1() -> Self {
        Self {
            max_causes: 8,
            max_encoded_bytes: 16_384,
            max_type_bytes: 128,
            max_message_bytes: 2_048,
        }
    }

    /// The v1 descriptor in `server_capabilities`, or `None` when it is
    /// absent, names another version or is malformed.
    pub(crate) fn from_server_capabilities(capabilities: &Value) -> Option<Self> {
        let descriptor = capabilities.get(SERVER_CAPABILITY)?.as_object()?;
        if descriptor.get("version")?.as_u64()? != 1 {
            return None;
        }
        let bound = |name: &str| {
            descriptor
                .get(name)?
                .as_u64()
                .filter(|value| *value > 0)
                .and_then(|value| usize::try_from(value).ok())
        };
        Some(Self {
            max_causes: bound("max_causes")?,
            max_encoded_bytes: bound("max_encoded_bytes")?,
            max_type_bytes: bound("max_type_bytes")?,
            max_message_bytes: bound("max_message_bytes")?,
        })
    }
}

/// The descriptor from this worker's newest registration, shared by clones.
#[derive(Debug, Default)]
pub(crate) struct Negotiation(Mutex<Option<Bounds>>);

impl Negotiation {
    pub(crate) fn observe(&self, server_capabilities: &Value) {
        if let Ok(mut bounds) = self.0.lock() {
            *bounds = Bounds::from_server_capabilities(server_capabilities);
        }
    }

    pub(crate) fn bounds(&self) -> Option<Bounds> {
        self.0.lock().ok().and_then(|bounds| *bounds)
    }
}

/// The consecutive portable causes starting at `next`, immediate cause first.
pub(crate) fn portable_chain(mut next: Option<&(dyn StdError + 'static)>) -> Vec<(String, String)> {
    let mut chain = Vec::new();
    let mut seen: Vec<*const FailureCause> = Vec::new();
    while let Some(link) = next {
        let Some(cause) = link.downcast_ref::<FailureCause>() else {
            break;
        };
        let address: *const FailureCause = cause;
        if chain.len() >= CHAIN_LIMIT || seen.contains(&address) {
            break;
        }
        seen.push(address);
        chain.push((cause.failure_type.clone(), cause.message.clone()));
        next = link.source();
    }
    chain
}

/// The characters the Server strips before deciding that a message is blank
/// (Laravel's trim set), so a blank cause is never sent.
fn trimmed(ch: char) -> bool {
    matches!(ch,
        '\0' | '\t'..='\r' | ' ' | '\u{85}' | '\u{a0}' | '\u{ad}' |
        '\u{34f}' | '\u{61c}' | '\u{115f}' | '\u{1160}' | '\u{1680}' |
        '\u{17b4}' | '\u{17b5}' | '\u{180e}' | '\u{2000}'..='\u{200f}' |
        '\u{2028}' | '\u{2029}' | '\u{202f}' | '\u{205f}' |
        '\u{2060}'..='\u{2065}' | '\u{206a}'..='\u{206f}' | '\u{2800}' |
        '\u{3000}' | '\u{3164}' | '\u{feff}' | '\u{ffa0}' | '\u{1d159}' |
        '\u{1d173}'..='\u{1d17a}' | '\u{e0020}')
}

/// The message of a failure report. The Server refuses a blank one, and with it the
/// type, the details and whether the error is worth a retry.
pub(crate) fn reported_message(message: String, failure_type: &str) -> String {
    if message.chars().all(trimmed) {
        format!("{} was returned without a message.", failure_type.trim())
    } else {
        message
    }
}

fn representable(text: &str, maximum_bytes: usize) -> bool {
    text.len() <= maximum_bytes && !text.contains('\0') && !text.chars().all(trimmed)
}

/// The longest admissible prefix of `chain` as a v1 list, or `None` when it
/// is empty. Compact JSON with literal non-ASCII and solidus, as serde_json
/// and the Server encode it, is measured for the size bound.
pub(crate) fn bounded(chain: &[(String, String)], bounds: Bounds) -> Option<Value> {
    let mut records = Vec::new();
    let mut encoded = 2_usize;
    for (failure_type, message) in chain.iter().take(bounds.max_causes) {
        if !representable(failure_type, bounds.max_type_bytes)
            || !representable(message, bounds.max_message_bytes)
        {
            break;
        }
        let record = json!({"type": failure_type, "message": message});
        let size = serde_json::to_vec(&record)
            .map(|bytes| bytes.len())
            .unwrap_or(usize::MAX)
            .saturating_add(usize::from(!records.is_empty()));
        if encoded.saturating_add(size) > bounds.max_encoded_bytes {
            break;
        }
        encoded += size;
        records.push(record);
    }
    (!records.is_empty()).then_some(Value::Array(records))
}

/// Why a report that carried causes must be sent again without them:
/// the Server recorded nothing for either refusal.
pub(crate) fn resend_without_causes(rejection: &crate::ActivityTaskRejection) -> bool {
    match (rejection.status, rejection.reason.as_str()) {
        (409, READER_UNAVAILABLE) => {
            tracing::info!(
                target: "durable_workflow::activity",
                task_id = %rejection.task_id,
                "no workflow worker on the queue reads activity failure causes; reporting the failure without them"
            );
            true
        }
        (422, INVALID) => {
            // An SDK encoding bug. Name the rule and path, never cause text.
            let rule = rejection.body["rule"].as_str().unwrap_or("unknown");
            let path = rejection.body["path"].as_str().unwrap_or("unknown");
            tracing::error!(
                target: "durable_workflow::activity",
                task_id = %rejection.task_id,
                rule,
                path,
                "the Server refused this worker's activity failure causes; reporting the failure without them"
            );
            true
        }
        _ => false,
    }
}

/// Whether `error` is the Server's refusal to give this worker a history
/// page that retains causes. The task cannot continue on this worker.
pub(crate) fn reader_required(error: &crate::Error) -> bool {
    let crate::Error::Http { status, body } = error else {
        return false;
    };
    status.as_u16() == 409
        && serde_json::from_str::<Value>(body)
            .is_ok_and(|body| body["reason"].as_str() == Some(READER_REQUIRED))
}

/// The workflow-task failure a worker reports after a reader refusal.
pub(crate) fn reader_required_task_failure() -> Value {
    json!({
        "type": "ActivityFailureCausesReaderRequired",
        "reason": READER_REQUIRED,
        "message": "The Server refused this worker a workflow history page that retains activity failure causes. Register activity_failure_cause_chain_reader.",
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v1() -> Bounds {
        Bounds::from_server_capabilities(&json!({"activity_failure_cause_chain": {
            "version": 1, "max_causes": 8, "max_encoded_bytes": 16384,
            "max_type_bytes": 128, "max_message_bytes": 2048}}))
        .unwrap()
    }

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../tests/fixtures/activity-failure-causes-v1.json"
        ))
        .unwrap()
    }

    fn pairs(list: &Value) -> Vec<(String, String)> {
        list.as_array()
            .unwrap()
            .iter()
            .map(|cause| {
                (
                    cause["type"].as_str().unwrap().to_owned(),
                    cause["message"].as_str().unwrap().to_owned(),
                )
            })
            .collect()
    }

    #[test]
    fn the_shared_two_cause_vector_is_sent_whole_at_173_bytes() {
        let fixture = fixture();
        let chain = pairs(&fixture["causes"]);
        let list = bounded(&chain, v1()).unwrap();
        assert_eq!(list, fixture["causes"]);
        assert_eq!(serde_json::to_vec(&list).unwrap().len(), 173);
        assert_eq!(fixture["encoded_causes_bytes"], 173);
    }

    #[test]
    fn native_source_chains_map_immediate_cause_first_and_stop_at_a_plain_error() {
        let fixture = fixture();
        let causes = pairs(&fixture["causes"]);
        let inner = FailureCause::new(&causes[1].0, &causes[1].1)
            .with_source(std::io::Error::other("not portable"));
        let outer = FailureCause::new(&causes[0].0, &causes[0].1).with_source(inner);
        let top =
            crate::ActivityError::new("ledger.limit_exceeded", "The ledger limit was exceeded")
                .with_source(outer);
        assert_eq!(portable_chain(top.source()), causes);

        let plain_first =
            crate::ActivityError::new("t", "m").with_source(std::io::Error::other("wrapper"));
        assert!(portable_chain(plain_first.source()).is_empty());
    }

    #[test]
    fn descriptor_gating_requires_exact_version_one_and_positive_integer_bounds() {
        let valid = json!({"version":1,"max_causes":8,"max_encoded_bytes":16384,
            "max_type_bytes":128,"max_message_bytes":2048});
        assert!(Bounds::from_server_capabilities(&json!({})).is_none());
        assert!(
            Bounds::from_server_capabilities(&json!({"activity_failure_cause_chain": true}))
                .is_none()
        );
        for (field, value) in [
            ("version", json!(2)),
            ("version", json!("1")),
            ("version", json!(1.0)),
            ("max_causes", json!(0)),
            ("max_encoded_bytes", json!(-1)),
            ("max_type_bytes", json!("128")),
            ("max_message_bytes", Value::Null),
        ] {
            let mut descriptor = valid.clone();
            descriptor[field] = value;
            assert!(
                Bounds::from_server_capabilities(
                    &json!({"activity_failure_cause_chain": descriptor})
                )
                .is_none(),
                "{field}"
            );
        }
        let negotiation = Negotiation::default();
        assert_eq!(negotiation.bounds(), None);
        negotiation.observe(&json!({"activity_failure_cause_chain": valid}));
        assert_eq!(negotiation.bounds(), Some(v1()));
        // A later registration without the descriptor turns sending off.
        negotiation.observe(&json!({}));
        assert_eq!(negotiation.bounds(), None);
    }

    #[test]
    fn bounding_keeps_the_longest_admissible_prefix() {
        let ok = |n: usize| (format!("t{n}"), format!("m{n}"));
        let nine: Vec<_> = (0..9).map(ok).collect();
        assert_eq!(bounded(&nine, v1()).unwrap().as_array().unwrap().len(), 8);

        for bad in [
            (String::new(), "m".to_owned()),
            (" \t".to_owned(), "m".to_owned()),
            ("t".to_owned(), "\u{feff}\u{3000}".to_owned()),
            ("t".to_owned(), "a\0b".to_owned()),
            ("t".repeat(129), "m".to_owned()),
            ("t".to_owned(), "é".repeat(1025)),
        ] {
            let chain = vec![ok(0), bad.clone(), ok(2)];
            assert_eq!(
                pairs(&bounded(&chain, v1()).unwrap()),
                vec![ok(0)],
                "{bad:?}"
            );
            assert_eq!(bounded(&[bad], v1()), None);
        }
        // Strings at the limits are kept exactly, including outer whitespace.
        let exact = vec![("t".repeat(128), format!(" {} ", "é".repeat(1023)))];
        assert_eq!(pairs(&bounded(&exact, v1()).unwrap()), exact);

        // Eight maximal messages exceed 16 KiB; the list stops before the cause
        // that would cross the bound.
        let large: Vec<_> = (0..8)
            .map(|n| (format!("t{n}"), "m".repeat(2048)))
            .collect();
        let list = bounded(&large, v1()).unwrap();
        assert_eq!(list.as_array().unwrap().len(), 7);
        assert!(serde_json::to_vec(&list).unwrap().len() <= 16_384);

        // Escapes count as encoded: a message of quotes doubles in size.
        let tight = Bounds {
            max_encoded_bytes: 40,
            ..v1()
        };
        assert_eq!(bounded(&[("t".into(), "\"".repeat(8))], tight), None);
        assert!(bounded(&[("t".into(), "\"".repeat(5))], tight).is_some());
        assert_eq!(bounded(&[], v1()), None);
    }

    fn rejection(status: u16, body: Value) -> crate::ActivityTaskRejection {
        crate::ActivityTaskRejection {
            operation: "fail".into(),
            status,
            reason: body["reason"].as_str().unwrap_or_default().into(),
            task_id: "task".into(),
            activity_attempt_id: "attempt".into(),
            cancel_requested: false,
            can_continue: None,
            run_closed_reason: None,
            body,
        }
    }

    #[test]
    fn only_the_two_unrecorded_cause_refusals_resend() {
        assert!(resend_without_causes(&rejection(
            409,
            json!({"reason": READER_UNAVAILABLE, "recorded": false})
        )));
        assert!(resend_without_causes(&rejection(
            422,
            json!({"reason": INVALID, "rule": "blank", "path": "failure.causes.0.type"})
        )));
        assert!(!resend_without_causes(&rejection(
            409,
            json!({"reason": "stale_attempt"})
        )));
        assert!(!resend_without_causes(&rejection(
            422,
            json!({"reason": READER_UNAVAILABLE})
        )));
    }

    #[test]
    fn reader_required_is_recognized_only_from_its_409_reason() {
        let http = |status: u16, body: Value| crate::Error::Http {
            status: reqwest::StatusCode::from_u16(status).unwrap(),
            body: body.to_string(),
        };
        assert!(reader_required(&http(
            409,
            json!({"reason": READER_REQUIRED})
        )));
        assert!(!reader_required(&http(
            422,
            json!({"reason": READER_REQUIRED})
        )));
        assert!(!reader_required(&http(
            409,
            json!({"reason": "lease_expired"})
        )));
    }

    fn activity_failure() -> Value {
        let fixture = fixture();
        let chain = pairs(&fixture["causes"]);
        let error: crate::Error =
            crate::ActivityError::new("ledger.limit_exceeded", "The ledger limit was exceeded")
                .with_details(crate::AvroValue::Long(7))
                .with_source(
                    FailureCause::new(&chain[0].0, &chain[0].1)
                        .with_source(FailureCause::new(&chain[1].0, &chain[1].1)),
                )
                .into();
        let report = crate::activity_error::ActivityFailureReport::from_error(
            &error,
            "RustActivityFailure",
            false,
        );
        assert_eq!(report.causes, chain);
        let legacy = crate::activity_error::ActivityFailureReport::from_error(
            &error,
            "RustActivityFailure",
            false,
        )
        .into_remote_wire(None)
        .unwrap();
        assert!(legacy.get("causes").is_none(), "no descriptor, no list");
        let failure = report.into_remote_wire(Some(v1())).unwrap();
        assert_eq!(failure["causes"], fixture["causes"]);
        assert_eq!(failure["type"], "ledger.limit_exceeded");
        assert_eq!(failure["non_retryable"], false);
        assert_eq!(failure["details"]["blob"], "wwHioz3/VYAiNwQO");
        failure
    }

    async fn report(replies: Vec<(u16, Value)>) -> (crate::Result<Value>, Vec<Value>) {
        let (client, requests) = crate::update_outcome::tests::server(replies).await;
        let mut failure = activity_failure();
        // Details would add a discovery request; this test is about causes.
        failure.as_object_mut().unwrap().remove("details");
        let result = client
            .fail_activity_task_with_failure("task", "attempt", "owner", failure)
            .await;
        let bodies = requests
            .await
            .unwrap()
            .into_iter()
            .map(|request| {
                assert_eq!(request.path, "/api/worker/activity-tasks/task/fail");
                serde_json::from_str(&request.body).unwrap()
            })
            .collect();
        (result, bodies)
    }

    fn recorded() -> (u16, Value) {
        (
            200,
            json!({"task_id":"task","activity_attempt_id":"attempt","recorded":true,"outcome":"failed"}),
        )
    }

    #[tokio::test]
    async fn cause_refusals_resend_the_same_failure_once_without_the_list() {
        for refusal in [
            json!({"reason": READER_UNAVAILABLE, "recorded": false}),
            json!({"reason": INVALID, "rule": "encoded_too_large", "path": "failure.causes", "recorded": false}),
        ] {
            let status = if refusal["reason"] == INVALID {
                422
            } else {
                409
            };
            let (result, bodies) = report(vec![(status, refusal), recorded()]).await;
            assert_eq!(result.unwrap()["recorded"], true);
            assert_eq!(bodies.len(), 2);
            let mut expected = bodies[0].clone();
            assert!(expected["failure"]["causes"].is_array());
            expected["failure"]
                .as_object_mut()
                .unwrap()
                .remove("causes");
            assert_eq!(bodies[1], expected);
        }
    }

    #[tokio::test]
    async fn other_refusals_are_not_resent() {
        let (result, bodies) = report(vec![(409, json!({"reason": "stale_attempt"}))]).await;
        assert!(matches!(result, Err(crate::Error::ActivityTaskRejected(_))));
        assert_eq!(bodies.len(), 1);
        let (result, bodies) = report(vec![recorded()]).await;
        assert_eq!(result.unwrap()["recorded"], true);
        assert_eq!(bodies.len(), 1);
    }

    #[tokio::test]
    async fn registration_reads_the_descriptor_and_a_workflow_worker_declares_the_reader() {
        let descriptor = json!({"version":1,"max_causes":8,"max_encoded_bytes":16384,
            "max_type_bytes":128,"max_message_bytes":2048});
        let registered = |capabilities: Value| {
            (
                200,
                json!({"worker_id":"worker","registered":true,"task_queue":"queue",
                    "server_capabilities": capabilities}),
            )
        };
        let (client, requests) = crate::update_outcome::tests::server(vec![
            registered(json!({SERVER_CAPABILITY: descriptor})),
            registered(json!({})),
        ])
        .await;
        client
            .register_worker_with_command_contracts(
                "worker",
                "queue",
                vec![],
                vec!["a".into()],
                1,
                1,
                vec![],
                json!({}),
            )
            .await
            .unwrap();
        assert_eq!(client.failure_reports.causes.bounds(), Some(v1()));
        client
            .register_worker_with_command_contracts(
                "worker",
                "queue",
                vec![],
                vec!["a".into()],
                1,
                1,
                vec![],
                json!({}),
            )
            .await
            .unwrap();
        assert_eq!(client.failure_reports.causes.bounds(), None);
        requests.await.unwrap();

        let (client, requests) =
            crate::update_outcome::tests::server(vec![registered(json!({}))]).await;
        let mut worker = crate::Worker::new(client, "queue").worker_id("worker");
        worker.register_workflow("flow", |_ctx, _input| async move { Ok(json!(null)) });
        worker.register().await.unwrap();
        let requests = requests.await.unwrap();
        let body: Value = serde_json::from_str(&requests.last().unwrap().body).unwrap();
        assert!(body["capabilities"]
            .as_array()
            .unwrap()
            .iter()
            .any(|flag| flag == READER_CAPABILITY));
    }

    #[tokio::test]
    async fn a_reader_required_history_page_fails_the_task_without_retrying_the_page() {
        let wire = json!({"task": {"task_id":"task-1", "run_id":"run-1", "workflow_type":"example",
            "payload_codec":"avro", "lease_owner":"worker-1", "workflow_task_attempt":7,
            "next_history_page_token":"page-2", "history_events":[]}});
        let renewed = json!({"task_id":"task-1", "workflow_task_attempt":7, "lease_owner":"worker-1",
            "renewed":true, "reason":null, "task_status":"leased", "run_status":"waiting",
            "lease_expires_at":"2099-01-01T00:00:00Z", "cancellation_request":null});
        let (client, requests) = crate::update_outcome::tests::server(vec![
            (200, renewed),
            (200, json!({"task_id":"task-1","recorded":true})),
        ])
        .await;
        let claim =
            crate::workflow_hydration::HydrationClaim::from_poll(&wire, "worker-1", "default")
                .unwrap();
        assert!(claim.is_some());
        let result = crate::workflow_hydration::HydrationClaim::protect(claim, &client, async {
            Err::<(), _>(crate::Error::Http {
                status: reqwest::StatusCode::CONFLICT,
                body: json!({"reason": READER_REQUIRED}).to_string(),
            })
        })
        .await;
        assert!(matches!(
            result,
            Err(crate::Error::WorkflowHydrationFaultSettled)
        ));
        let requests = requests.await.unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[1].path, "/api/worker/workflow-tasks/task-1/fail");
        let body: Value = serde_json::from_str(&requests[1].body).unwrap();
        assert_eq!(body["failure"]["reason"], READER_REQUIRED);
    }
}
