use super::*;
use runtime_payloads::Reference;

pub(super) type PolicyCache = [Option<(Instant, Policy)>; 2];
const COMPLETION_SCHEMA: &str = "durable-workflow.v2.payload-completion-context.v1";
const COMPLETION_HEADER: &str = "x-durable-workflow-payload-completion";

/// The namespace's external payload storage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Storage {
    Unconfigured,
    /// It's configured, but the Server can't reach it.
    Away,
    Available,
}

#[derive(Clone, Debug)]
pub(super) struct Policy {
    threshold: usize,
    max_bytes: usize,
    request_bytes: usize,
    completion_request_bytes: std::result::Result<Option<usize>, ()>,
    timeout: Duration,
    storage: Storage,
    completion_context: bool,
}

/// How long the uploads of a request may take together if all its payloads also
/// fit inline. The shortest lease of a workflow task lasts 10 seconds.
const OPTIONAL_UPLOADS: Duration = Duration::from_secs(5);
pub(super) const DEFAULT_PAYLOAD_BYTES: usize = 2 * 1024 * 1024;
const TOO_LARGE: &str = "payload_too_large: ";
/// The most that the answer to an update or a query may have, encoded.
pub(super) const ANSWER_BYTES: usize = 262_144;

/// A heartbeat's details that the Server doesn't take.
pub(super) fn heartbeat_too_large(bytes: usize, limit: usize) -> Error {
    Error::Codec(format!(
        "{TOO_LARGE}the heartbeat's details have {bytes} bytes when they are encoded, but the limit is {limit} bytes"
    ))
}

/// Whether a payload is larger than the Server takes, however often it is sent.
pub(super) fn is_too_large(error: &Error) -> bool {
    matches!(error, Error::Codec(message) if message.starts_with(TOO_LARGE))
}

/// Why the encoded answer to an update or a query can't be sent.
pub(super) fn answer_too_large(what: &str, envelope: &Value) -> Option<String> {
    let bytes = envelope["blob"].as_str().map_or(0, str::len);
    (bytes > ANSWER_BYTES).then(|| {
        format!(
            "{what} has {bytes} bytes when it is encoded, but the limit is {ANSWER_BYTES} bytes"
        )
    })
}

/// How long a discovered payload policy is used before it is refreshed.
const POLICY_TTL: Duration = Duration::from_secs(60);
/// After a failed refresh, how long the last-known policy is kept before
/// discovery is tried again.
const POLICY_OUTAGE_RETRY: Duration = Duration::from_secs(10);

fn policy_role(protocol: RequestProtocol) -> usize {
    usize::from(matches!(
        protocol,
        RequestProtocol::DefaultWorker | RequestProtocol::Worker(_)
    ))
}

/// An outage of the storage, after which the same request can be sent.
fn unavailable(why: &str) -> Error {
    Error::Http {
        status: reqwest::StatusCode::SERVICE_UNAVAILABLE,
        body: json!({"reason": "external_payload_unavailable", "retryable": true,
            "message": format!("{why}, which is unavailable")})
        .to_string(),
    }
}

fn unsupported(message: &str) -> Error {
    Error::Codec(format!("external_payload_unsupported: {message}"))
}

impl Policy {
    fn from_info(info: &Value) -> Result<Self> {
        let positive = |value: &Value| {
            value
                .as_u64()
                .and_then(|n| usize::try_from(n).ok())
                .filter(|n| *n > 0)
        };
        let request_bytes = if let Some(limit) = info.pointer("/limits/max_payload_bytes") {
            positive(limit).ok_or_else(|| unsupported("invalid ordinary request limit"))?
        } else {
            DEFAULT_PAYLOAD_BYTES
        };
        let completion_request_bytes = info
            .pointer("/limits/max_workflow_task_completion_bytes")
            .map(|limit| positive(limit).ok_or(()))
            .transpose();
        let storage = &info["namespace"]["external_payload_storage"];
        let manifest = &storage["transport"];
        if manifest.is_null() {
            return Ok(Self {
                threshold: request_bytes,
                max_bytes: request_bytes,
                request_bytes,
                completion_request_bytes,
                timeout: Duration::from_secs(30),
                storage: Storage::Unconfigured,
                completion_context: false,
            });
        }
        if manifest["schema"] != "durable-workflow.v2.runtime-external-payload-transport.v1"
            || manifest["version"] != 1
            || manifest["reference_schema"] != runtime_payloads::SCHEMA
            || manifest["mode"] != "authenticated_namespace_runtime"
            || manifest["upload"]["method"] != "POST"
            || manifest["upload"]["path"] != "/api/external-payloads/v1"
            || manifest["fetch"]["method"] != "GET"
            || manifest["fetch"]["path_template"] != "/api/external-payloads/v1/{referenceId}"
        {
            return Err(unsupported("invalid runtime transport manifest"));
        }
        let threshold = positive(&storage["threshold_bytes"])
            .ok_or_else(|| unsupported("invalid inline threshold"))?;
        let max_bytes = positive(&manifest["limits"]["max_payload_bytes"])
            .filter(|max| *max >= threshold)
            .ok_or_else(|| unsupported("invalid upload limit"))?;
        let timeout = positive(&manifest["limits"]["request_timeout_seconds"])
            .ok_or_else(|| unsupported("invalid upload timeout"))?;
        Ok(Self {
            threshold,
            max_bytes,
            request_bytes,
            completion_request_bytes,
            timeout: Duration::from_secs(timeout as u64),
            storage: match storage["status"].as_str() {
                Some("available") => Storage::Available,
                Some("unconfigured" | "disabled" | "unsupported") => Storage::Unconfigured,
                _ => Storage::Away,
            },
            completion_context: manifest["upload"]["completion_context"]["schema"]
                == COMPLETION_SCHEMA
                && manifest["upload"]["completion_context"]["header"]
                    == "X-Durable-Workflow-Payload-Completion",
        })
    }
}

/// A payload of a request that isn't in the storage yet.
#[derive(Debug)]
struct Payload {
    path: String,
    bytes: usize,
    /// What the request has besides, if it has to keep the limit as a whole.
    rest: usize,
    slot: Slot,
}

/// How the Server takes a payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Slot {
    /// Inline or as a reference.
    Any,
    Inline,
    /// The details of a failure, which is reported without them if they are too
    /// large.
    Details,
}

impl Policy {
    fn fits(&self, payload: &Payload) -> bool {
        payload.bytes + payload.rest <= self.request_bytes
    }

    fn stores(&self, payload: &Payload) -> bool {
        payload.slot != Slot::Inline
            && self.storage == Storage::Available
            && payload.bytes <= self.max_bytes
    }

    /// Why a payload can't be sent, neither inline nor through the storage.
    fn refusal(&self, body: &Value, payload: &Payload) -> Option<Error> {
        if self.fits(payload) || self.stores(payload) {
            return None;
        }
        let what = describe(body, &payload.path);
        let stored = payload.slot != Slot::Inline && self.storage != Storage::Unconfigured;
        let bytes = payload.bytes + if stored { 0 } else { payload.rest };
        if stored && bytes <= self.max_bytes {
            return Some(unavailable(&format!(
                "{what} has {bytes} bytes and has to go to the external payload storage"
            )));
        }
        let limit = if stored {
            format!(
                "the external payload storage takes at most {} bytes",
                self.max_bytes
            )
        } else {
            format!("the limit is {} bytes", self.request_bytes)
        };
        let advice = if stored || payload.slot == Slot::Inline {
            ""
        } else {
            ". With external payload storage, it can be larger"
        };
        Some(Error::Codec(format!(
            "{TOO_LARGE}{what} has {bytes} bytes when it is encoded, but {limit}{advice}"
        )))
    }
}

/// Names the payload at `path` for an error message.
fn describe(body: &Value, path: &str) -> String {
    let parts: Vec<_> = path.trim_start_matches('/').split('/').collect();
    let field = parts.last().copied().unwrap_or_default().replace('_', " ");
    match parts.as_slice() {
        ["commands", index, ..] => {
            let command = &body["commands"][index.parse::<usize>().unwrap_or_default()]["type"];
            format!(
                "the {field} of the command {}",
                command.as_str().unwrap_or_default()
            )
        }
        _ => format!("the {field}"),
    }
}

impl Client {
    /// Moves payloads into the namespace's external storage: those above its
    /// threshold, and the largest others if the request is too large otherwise.
    ///
    /// If one can't be stored, it goes inline where it fits, and so do all the
    /// others. A payload that doesn't fit inline has to wait for the storage.
    pub(super) async fn externalize_runtime_payloads(
        &self,
        body: &mut Value,
        path: &str,
        protocol: RequestProtocol,
    ) -> Result<()> {
        let mut size = crate::failure_reporting::encoded_size(body)?;
        let mut payloads = payloads(body, path, protocol, self.protection_enabled())?;
        for payload in &mut payloads {
            if path.starts_with("/worker/activity-tasks/") {
                payload.rest = size.saturating_sub(payload.bytes);
            }
        }
        let workflow_completion = is_workflow_completion(path, protocol);
        if payloads.is_empty() && !workflow_completion {
            return Ok(());
        }
        let policy = self.admitting_policy(body, &mut payloads, protocol).await?;
        let completion_bytes = if workflow_completion {
            policy
                .completion_request_bytes
                .map_err(|()| unsupported("invalid workflow completion request limit"))?
        } else {
            None
        };
        let optional = payloads.iter().all(|payload| policy.fits(payload));
        let limit = completion_bytes.unwrap_or(policy.request_bytes);
        if policy.storage == Storage::Away && workflow_completion && size > limit {
            return Err(unavailable(&format!(
                "the request has {size} bytes, but only {limit} bytes go without the external payload storage"
            )));
        }
        payloads.retain(|payload| policy.stores(payload));
        if payloads.is_empty() {
            return Ok(());
        }
        payloads.sort_by_key(|payload| std::cmp::Reverse(payload.bytes));
        let deadline = tokio::time::Instant::now() + OPTIONAL_UPLOADS;
        let mut stored = HashMap::<String, Value>::new();
        for payload in payloads {
            if payload.bytes <= policy.threshold && size <= limit {
                break;
            }
            let upload = Upload::of(body, &payload.path)?;
            let reference = match stored.get(&upload.sha256) {
                Some(reference) => reference.clone(),
                None => {
                    let sending = self.upload(body, path, protocol, &policy, &upload);
                    let sent = if optional {
                        tokio::time::timeout_at(deadline, sending)
                            .await
                            .unwrap_or(Err(Error::Timeout))
                    } else {
                        sending.await
                    };
                    match sent {
                        Ok(reference) => reference,
                        Err(error) if policy.fits(&payload) && size <= limit => {
                            tracing::warn!(
                                target: "durable_workflow::worker",
                                path,
                                error = %error,
                                "the external payload storage didn't take a payload; sending what fits inline"
                            );
                            break;
                        }
                        Err(error) => return Err(error),
                    }
                }
            };
            size = size.saturating_sub(payload.bytes)
                + crate::failure_reporting::encoded_size(&reference)?;
            replace(body, &payload.path, reference.clone())?;
            stored.insert(upload.sha256, reference);
        }
        Ok(())
    }

    /// The payload policy, if it admits every payload. It's read again before
    /// one is refused, because the storage may have been set up since. Details
    /// that are too large are left out.
    async fn admitting_policy(
        &self,
        body: &mut Value,
        payloads: &mut Vec<Payload>,
        protocol: RequestProtocol,
    ) -> Result<Policy> {
        let policy = self.runtime_upload_policy(protocol).await?;
        let admits = |payload: &Payload| policy.fits(payload) || policy.stores(payload);
        if payloads.iter().all(admits) {
            return Ok(policy);
        }
        self.expire_runtime_upload_policy(protocol);
        let policy = self.runtime_upload_policy(protocol).await?;
        let mut kept = Vec::new();
        for payload in payloads.drain(..) {
            match policy.refusal(body, &payload) {
                None => kept.push(payload),
                Some(error) if payload.slot == Slot::Details && is_too_large(&error) => {
                    tracing::warn!(
                        target: "durable_workflow::worker",
                        error = %error,
                        "reporting a failure without its details, because they are too large"
                    );
                    if let Some(details) = body.pointer_mut(&payload.path) {
                        *details = Value::Null;
                    }
                }
                Some(error) => return Err(error),
            }
        }
        *payloads = kept;
        Ok(policy)
    }

    /// Whether the Server takes these payloads of a request, without storing any.
    pub(super) async fn check_payload_sizes(
        &self,
        body: &mut Value,
        path: &str,
        protocol: RequestProtocol,
    ) -> Result<()> {
        let mut payloads = payloads(body, path, protocol, self.protection_enabled())?;
        if !payloads.is_empty() {
            self.admitting_policy(body, &mut payloads, protocol).await?;
        }
        Ok(())
    }

    /// The Server's limit for one encoded payload, as it was last read.
    pub(super) fn known_payload_limit(&self, protocol: RequestProtocol) -> usize {
        let cached = self.runtime_upload_policy.lock();
        cached
            .ok()
            .and_then(|cached| Some(cached[policy_role(protocol)].as_ref()?.1.request_bytes))
            .unwrap_or(DEFAULT_PAYLOAD_BYTES)
    }

    /// The limit for a whole request, as it was last read.
    pub(super) fn known_request_limit(&self, path: &str, protocol: RequestProtocol) -> usize {
        let cached = self.runtime_upload_policy.lock().ok();
        let completion = cached
            .as_ref()
            .and_then(|cached| cached[policy_role(protocol)].as_ref())
            .and_then(|(_, policy)| policy.completion_request_bytes.ok()?);
        drop(cached);
        completion
            .filter(|_| is_workflow_completion(path, protocol))
            .unwrap_or_else(|| self.known_payload_limit(protocol))
    }

    /// Stores one payload and returns the Server's reference to it.
    async fn upload(
        &self,
        body: &Value,
        path: &str,
        protocol: RequestProtocol,
        policy: &Policy,
        upload: &Upload,
    ) -> Result<Value> {
        let completion = if policy.completion_context
            && matches!(
                protocol,
                RequestProtocol::DefaultWorker | RequestProtocol::Worker(_)
            ) {
            completion_context(body, path, &upload.path)
        } else {
            None
        };
        let request = self
            .runtime_payload_request(
                reqwest::Method::POST,
                "/external-payloads/v1",
                protocol,
                false,
            )?
            .timeout(policy.timeout)
            .header(reqwest::header::CONTENT_TYPE, "application/octet-stream")
            .header("X-Durable-Workflow-Payload-Codec", DEFAULT_CODEC)
            .header("X-Durable-Workflow-Payload-Size", upload.blob.len())
            .header("X-Durable-Workflow-Payload-SHA256", &upload.sha256)
            .body(upload.blob.clone())
            .build()
            .map_err(TransportError::error)?;
        let response = self
            .runtime_payload_json(request, protocol, 64 * 1024, completion)
            .await?;
        if response["schema"] != "durable-workflow.v2.runtime-external-payload-upload.v1"
            || response["transport_version"] != 1
        {
            return Err(unsupported("invalid upload response"));
        }
        let reference = Reference::parse(
            &json!({"codec": DEFAULT_CODEC, "external_payload": response["reference"]}),
        )?
        .ok_or_else(|| unsupported("missing upload reference"))?;
        if reference.size_bytes != upload.blob.len() || reference.sha256 != upload.sha256 {
            return Err(Error::Codec(
                "external_payload_integrity_mismatch: upload response differs from submitted bytes"
                    .into(),
            ));
        }
        Ok(serde_json::to_value(reference)?)
    }

    async fn runtime_upload_policy(&self, protocol: RequestProtocol) -> Result<Policy> {
        let role = policy_role(protocol);
        let cached = self
            .runtime_upload_policy
            .lock()
            .map_err(|_| unsupported("discovery cache poisoned"))?[role]
            .clone();
        if let Some((checked, policy)) = &cached {
            if checked.elapsed() < POLICY_TTL {
                return Ok(policy.clone());
            }
        }
        // Discovery uses the control-plane header with this operation's credential
        // role, so a worker never needs the application's client token.
        let read = || async {
            let request = self
                .runtime_payload_request(reqwest::Method::GET, "/cluster/info", protocol, true)?
                .build()
                .map_err(TransportError::error)?;
            self.runtime_payload_json(request, protocol, 2 * 1024 * 1024, None)
                .await
        };
        let info = match cached {
            // An expired policy is refreshed with one attempt. Through a
            // cluster-info outage the last-known policy keeps reports moving,
            // and discovery is tried again after a short pause, not before
            // every request.
            Some((_, stale)) => match read().await {
                Ok(info) => info,
                Err(error) if crate::cluster_info_failure_is_transient(&error) => {
                    tracing::warn!(
                        target: "durable_workflow::worker",
                        error = %error,
                        "cluster info unavailable; keeping the last-known payload policy"
                    );
                    let retry_at = Instant::now()
                        .checked_sub(POLICY_TTL.saturating_sub(POLICY_OUTAGE_RETRY))
                        .unwrap_or_else(Instant::now);
                    self.runtime_upload_policy
                        .lock()
                        .map_err(|_| unsupported("discovery cache poisoned"))?[role] =
                        Some((retry_at, stale.clone()));
                    return Ok(stale);
                }
                Err(error) => return Err(error),
            },
            // Without any policy, a report cannot be encoded: wait out the
            // outage under the running worker's rules.
            None => self.retry_cluster_info(read).await?,
        };
        self.observe_avro_json_discovery(&info);
        let policy = Policy::from_info(&info)?;
        self.runtime_upload_policy
            .lock()
            .map_err(|_| unsupported("discovery cache poisoned"))?[role] =
            Some((Instant::now(), policy.clone()));
        Ok(policy)
    }

    /// Keeps the limits of `info` for a report that has no payload of its own,
    /// until a payload policy is read.
    pub(super) fn note_payload_limits(&self, info: &Value) {
        let read = Instant::now().checked_sub(POLICY_TTL);
        let (Some(read), Ok(policy)) = (read, Policy::from_info(info)) else {
            return;
        };
        if let Ok(mut cache) = self.runtime_upload_policy.lock() {
            for known in cache.iter_mut() {
                known.get_or_insert_with(|| (read, policy.clone()));
            }
        }
    }

    /// Read the payload policy again before the next use. If that fails, the
    /// last one still counts.
    fn expire_runtime_upload_policy(&self, protocol: RequestProtocol) {
        if let Ok(mut cache) = self.runtime_upload_policy.lock() {
            if let Some((read, _)) = &mut cache[policy_role(protocol)] {
                *read = read.checked_sub(POLICY_TTL).unwrap_or(*read);
            }
        }
    }

    /// Forget the cached payload policy, so the next report rediscovers it
    /// (after the Server refused a report as too large).
    pub(super) fn forget_runtime_upload_policy(&self, protocol: RequestProtocol) {
        if let Ok(mut cache) = self.runtime_upload_policy.lock() {
            cache[policy_role(protocol)] = None;
        }
    }

    fn runtime_payload_request(
        &self,
        method: reqwest::Method,
        path: &str,
        protocol: RequestProtocol,
        discovery: bool,
    ) -> Result<reqwest::RequestBuilder> {
        let mut request = self
            .http
            .request(method, format!("{}/api{path}", self.base_url))
            .header(reqwest::header::ACCEPT, "application/json")
            .header("X-Namespace", &self.namespace);
        request = match protocol {
            RequestProtocol::DefaultWorker if !discovery => request.header(
                "X-Durable-Workflow-Protocol-Version",
                WORKER_PROTOCOL_VERSION,
            ),
            RequestProtocol::Worker(version) if !discovery => {
                request.header("X-Durable-Workflow-Protocol-Version", version)
            }
            _ => request.header(
                "X-Durable-Workflow-Control-Plane-Version",
                CONTROL_PLANE_VERSION,
            ),
        };
        if let Some(token) = self.auth_token(protocol)? {
            request = request.bearer_auth(token);
        }
        Ok(request)
    }

    async fn runtime_payload_json(
        &self,
        request: reqwest::Request,
        protocol: RequestProtocol,
        limit: usize,
        completion: Option<reqwest::header::HeaderValue>,
    ) -> Result<Value> {
        let mut retries = 0;
        let mut bound_retry = false;
        loop {
            let mut attempt = request
                .try_clone()
                .ok_or_else(|| unsupported("upload body cannot be retried"))?;
            if bound_retry {
                if let Some(context) = &completion {
                    attempt
                        .headers_mut()
                        .insert(COMPLETION_HEADER, context.clone());
                }
            }
            let mut response = self
                .http
                .execute(attempt)
                .await
                .map_err(TransportError::error)?;
            let status = response.status();
            if response
                .content_length()
                .is_some_and(|size| size > limit as u64)
            {
                return Err(unsupported(
                    "runtime transport response exceeds its byte limit",
                ));
            }
            let mut bytes = Vec::new();
            while let Some(chunk) = response.chunk().await.map_err(TransportError::error)? {
                if chunk.len() > limit.saturating_sub(bytes.len()) {
                    return Err(unsupported(
                        "runtime transport response exceeds its byte limit",
                    ));
                }
                bytes.extend_from_slice(&chunk);
            }
            if !status.is_success() {
                let body = String::from_utf8_lossy(&bytes).into_owned();
                if let Some(failure) = protocol_failure(status, &body) {
                    return Err(Error::Protocol(Box::new(failure)));
                }
                let error = Error::Http { status, body };
                if !bound_retry
                    && completion.is_some()
                    && status == reqwest::StatusCode::SERVICE_UNAVAILABLE
                    && worker_storage_admission_body(&error).is_some_and(|body| {
                        body["reason"] == "storage_pressure" && body["storage_state"] == "draining"
                    })
                {
                    bound_retry = true;
                    continue;
                }
                // Upload bytes are content-addressed; a late refusal may safely
                // retry them. Never relax admission for ordinary mutations.
                let retry_error = worker_storage_admission_body(&error).and_then(|mut body| {
                    if request.method() == reqwest::Method::POST
                        && request.url().path().ends_with("/api/external-payloads/v1")
                        && body.get("request_admitted").is_none()
                    {
                        body["request_admitted"] = json!(false);
                        Some(Error::Http {
                            status,
                            body: body.to_string(),
                        })
                    } else {
                        None
                    }
                });
                if self
                    .wait_for_storage_admission(
                        retry_error.as_ref().unwrap_or(&error),
                        protocol,
                        None,
                        None,
                        None,
                        &mut retries,
                    )
                    .await
                {
                    // Try ordinary admission again after capacity recovers.
                    bound_retry = false;
                    continue;
                }
                return Err(error);
            }
            let value: Value = serde_json::from_slice(&bytes)
                .map_err(|_| unsupported("runtime transport response is not JSON"))?;
            if !value.is_object() {
                return Err(unsupported("runtime transport response must be an object"));
            }
            return Ok(value);
        }
    }
}

fn completion_context(
    body: &Value,
    path: &str,
    slot: &str,
) -> Option<reqwest::header::HeaderValue> {
    let parts: Vec<_> = path
        .split('?')
        .next()?
        .trim_start_matches('/')
        .split('/')
        .collect();
    let ["worker", family, task_id, operation] = parts.as_slice() else {
        return None;
    };
    let (kind, field) = match *family {
        "activity-tasks" => ("activity", "activity_attempt_id"),
        "workflow-tasks" => ("workflow", "workflow_task_attempt"),
        "query-tasks" => ("query", "query_task_attempt"),
        _ => return None,
    };
    if !matches!(*operation, "complete" | "fail") || task_id.is_empty() {
        return None;
    }
    let owner = body["lease_owner"].as_str().filter(|s| !s.is_empty())?;
    let attempt = &body[field];
    if kind == "activity" {
        attempt.as_str().filter(|s| !s.is_empty())?;
    } else {
        attempt.as_u64().filter(|n| *n > 0)?;
    }
    // These pointers come only from payload_paths, never from application maps.
    let slot: Vec<Value> = slot
        .trim_start_matches('/')
        .split('/')
        .map(|part| {
            part.parse::<u64>()
                .map(Value::from)
                .unwrap_or_else(|_| json!(part))
        })
        .collect();
    let context = json!({"schema": COMPLETION_SCHEMA, "kind": kind, "task_id": task_id,
        "attempt": attempt, "lease_owner": owner, "operation": operation, "slot": slot})
    .to_string();
    if context.len() > 4096 {
        return None;
    }
    reqwest::header::HeaderValue::from_str(&context).ok()
}

struct Upload {
    path: String,
    blob: String,
    sha256: String,
}

impl Upload {
    fn of(body: &Value, path: &str) -> Result<Self> {
        let blob = body.pointer(path).and_then(blob);
        let blob = blob.ok_or_else(|| unsupported("missing encoded blob"))?;
        Ok(Self {
            path: path.to_owned(),
            blob: blob.to_owned(),
            sha256: format!("{:x}", Sha256::digest(blob.as_bytes())),
        })
    }
}

/// The encoded bytes of an inline payload.
fn blob(value: &Value) -> Option<&str> {
    value.as_str().or_else(|| {
        (value.as_object().is_some_and(|map| map.len() == 2) && value["codec"] == DEFAULT_CODEC)
            .then(|| value["blob"].as_str())
            .flatten()
    })
}

/// The payloads of a request that aren't in the storage yet.
fn payloads(
    body: &Value,
    path: &str,
    protocol: RequestProtocol,
    protection_enabled: bool,
) -> Result<Vec<Payload>> {
    let mut payloads = Vec::new();
    for (path, slot) in payload_paths(body, path, protocol, protection_enabled) {
        let Some(value) = body.pointer(&path) else {
            continue;
        };
        Reference::parse(value)?;
        if let Some(bytes) = blob(value).map(str::len) {
            payloads.push(Payload {
                path,
                bytes,
                rest: 0,
                slot,
            });
        }
    }
    Ok(payloads)
}

fn replace(body: &mut Value, path: &str, reference: Value) -> Result<()> {
    let (parent, field) = path
        .rsplit_once('/')
        .ok_or_else(|| unsupported("invalid payload path"))?;
    let object = body
        .pointer_mut(parent)
        .and_then(Value::as_object_mut)
        .ok_or_else(|| unsupported("missing payload container"))?;
    if field == "payload" {
        object.remove("payload");
        object.insert("payload_reference".into(), reference);
        object.insert("payload_codec".into(), json!(DEFAULT_CODEC));
    } else {
        object.insert(
            field.to_owned(),
            json!({"codec": DEFAULT_CODEC, "external_payload": reference}),
        );
        if field == "result_envelope" {
            object.insert("result".into(), Value::Null);
        }
    }
    Ok(())
}

fn is_workflow_completion(path: &str, protocol: RequestProtocol) -> bool {
    if !matches!(
        protocol,
        RequestProtocol::DefaultWorker | RequestProtocol::Worker(_)
    ) {
        return false;
    }
    let path = path.split('?').next().unwrap_or(path);
    let parts: Vec<_> = path.strip_prefix('/').unwrap_or(path).split('/').collect();
    matches!(parts.as_slice(),
        ["worker", "workflow-tasks", task, "complete"]
        if !task.is_empty())
}

/// Where a request has payloads.
// Only protocol-owned slots are eligible; arbitrary application maps are not envelopes.
fn payload_paths(
    body: &Value,
    path: &str,
    protocol: RequestProtocol,
    protection_enabled: bool,
) -> Vec<(String, Slot)> {
    let path = path.split('?').next().unwrap_or(path);
    let parts: Vec<_> = path.trim_start_matches('/').split('/').collect();
    let mut paths: Vec<(String, Slot)> = Vec::new();
    if matches!(
        protocol,
        RequestProtocol::DefaultWorker | RequestProtocol::Worker(_)
    ) {
        match parts.as_slice() {
            ["worker", "workflow-tasks", _, "complete"]
            | ["worker", "workflow-tasks", _, "cancellation-scopes", "checkpoint"] => {
                let commands = body["commands"].as_array().into_iter().flatten();
                for (index, command) in commands.enumerate() {
                    command_payload_paths(index, command, protection_enabled, &mut paths);
                }
            }
            ["worker", "activity-tasks", _, "complete"] => {
                paths.push(("/result".into(), Slot::Any))
            }
            ["worker", "activity-tasks", _, "fail"] => {
                paths.push(("/failure/details".into(), Slot::Details));
            }
            ["worker", "query-tasks", _, "complete"] => {
                paths.push(("/result_envelope".into(), Slot::Inline));
            }
            _ => {}
        }
    } else {
        match parts.as_slice() {
            ["workflows", _, "signal-with-start", _] if protection_enabled => {
                paths.extend([
                    ("/input".into(), Slot::Any),
                    ("/signal_input".into(), Slot::Any),
                ]);
            }
            ["workflows" | "activities"]
            | ["workflows", _, "signal" | "query" | "update", _]
            | ["workflows", _, "runs", _, "signal" | "query" | "update", _]
            | ["workflows", _, "message-streams", _, "messages"] => {
                paths.push(("/input".into(), Slot::Any));
            }
            ["schedules"] | ["schedules", _] => paths.push(("/action/input".into(), Slot::Any)),
            ["service-endpoints", _, "services", _, "operations", _, "execute"] => {
                paths.push(("/arguments".into(), Slot::Any));
            }
            ["workflows", _, "runs", _, "streams", _, "items"] => {
                for item in 0..body["items"].as_array().map_or(0, Vec::len) {
                    paths.push((format!("/items/{item}/payload"), Slot::Any));
                }
            }
            _ => {}
        }
    }
    paths
}

fn command_payload_paths(
    index: usize,
    command: &Value,
    protection_enabled: bool,
    paths: &mut Vec<(String, Slot)>,
) {
    let kind = command["type"].as_str().unwrap_or_default();
    if let Some(field) = workflow_command_payload_field(kind) {
        let slot = match kind {
            "start_child_workflow" | "continue_as_new" if !protection_enabled => Slot::Inline,
            external_signal::COMMAND | "complete_update" => Slot::Inline,
            _ => Slot::Any,
        };
        paths.push((format!("/commands/{index}/{field}"), slot));
    }
    if kind == "record_local_activity" {
        for field in ["arguments", "result"] {
            paths.push((format!("/commands/{index}/{field}"), Slot::Any));
        }
    }
    if kind == "fail_workflow" {
        paths.push((
            format!("/commands/{index}/exception/details"),
            Slot::Details,
        ));
    }
    let items = command["workflow_stream"]["items"].as_array();
    for item in 0..items.map_or(0, Vec::len) {
        let path = format!("/commands/{index}/workflow_stream/items/{item}/payload");
        paths.push((path, Slot::Inline));
    }
}
