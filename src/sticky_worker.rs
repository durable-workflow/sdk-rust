//! Managed-worker caching is separate from the public full-history client API.

use super::*;
use sticky_workflow_cache::{complete_history, CacheKey, ResumeCursor, StickyWorkflowCache};

#[derive(Clone, Debug)]
pub(super) struct StickySnapshot {
    key: CacheKey,
    history: Vec<Value>,
    resume: Option<ResumeCursor>,
    /// The signal this claim delivers (sdk-rust#589).
    delivered: Vec<String>,
}

pub(super) struct ClearCacheOnDrop(pub Option<Arc<Mutex<StickyWorkflowCache>>>);
impl Drop for ClearCacheOnDrop {
    fn drop(&mut self) {
        if let Some(cache) = &self.0 {
            if let Ok(mut cache) = cache.lock() {
                cache.clear();
            }
        }
    }
}

/// Whether `events` run gap-free from `after + 1` (and, when given, end at `last`).
fn suffix_continues(events: &[Value], after: u64, last: Option<u64>) -> bool {
    let contiguous = events.iter().enumerate().all(|(index, event)| {
        event.is_object() && event["sequence"].as_u64() == Some(after + index as u64 + 1)
    });
    contiguous && last.is_none_or(|last| last == after + events.len() as u64)
}

fn invalid(message: &str) -> Error {
    Error::Codec(format!("sticky_history_invalid: {message}"))
}

impl Worker {
    /// Explicitly enable a bounded durable-history cache. Disabled by default.
    ///
    /// The encoded-byte limit excludes transient JSON decoding, replay, keys and
    /// cursor metadata. This never retains live workflow instances or session resources.
    pub fn sticky_cache(mut self, options: StickyCacheOptions) -> Result<Self> {
        if options.ttl.subsec_nanos() != 0 {
            return Err(invalid("sticky cache TTL must use whole seconds"));
        }
        let cache = StickyWorkflowCache::new(options.capacity, options.max_bytes, options.ttl)
            .map_err(invalid)?;
        self.client.sticky_cache = cache.enabled().then(|| Arc::new(Mutex::new(cache)));
        self.sticky_registration_confirmed = Arc::new(AtomicBool::new(false));
        Ok(self)
    }

    /// Select the deployment build identity used for registration, routing and cache keys.
    ///
    /// An omitted build ID uses the SDK identity for cache claims, preserving the
    /// Server's unversioned registration default. An explicit ID must be 1..=255 bytes.
    pub fn build_id(mut self, build_id: impl Into<String>) -> Self {
        self.client.worker_build_id = Some(build_id.into().trim().to_owned());
        let worker_id = self.worker_id.clone();
        self.worker_id(worker_id)
    }

    pub fn sticky_cache_metrics(&self) -> Result<StickyCacheMetrics> {
        self.client
            .sticky_cache
            .as_ref()
            .map_or(Ok(StickyCacheMetrics::default()), |cache| {
                Ok(cache
                    .lock()
                    .map_err(|_| Error::WorkflowStatePoisoned)?
                    .metrics(Instant::now()))
            })
    }

    pub(super) async fn poll_workflow_with_sticky_cache(
        &self,
        poll_request_id: &str,
    ) -> Result<(
        PollWorkflowTaskResponse,
        Option<StickySnapshot>,
        condition_input_order::Claim,
        Option<workflow_turn_replay::Claim>,
    )> {
        let registration = self
            .staged_registration
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?
            .clone();
        if self.client.sticky_cache.is_none() && registration.is_none() {
            return self
                .client
                .poll_workflow_task_response_with_request_id(
                    &self.worker_id,
                    &self.task_queue,
                    self.poll_timeout,
                    poll_request_id,
                    0,
                )
                .await
                .map(|(response, pending)| (response, None, pending, None));
        }
        let body = json!({"worker_id":self.worker_id,"task_queue":self.task_queue,
            "poll_request_id":poll_request_id,"timeout_seconds":long_poll_timeout_seconds(self.poll_timeout),
            "history_page_size":WORKFLOW_HISTORY_PAGE_SIZE,"build_id":self.client.worker_build_id});
        let protocol = if registration.is_some() {
            RequestProtocol::Worker(tracked_history::WORKER_PROTOCOL)
        } else {
            RequestProtocol::DefaultWorker
        };
        let mut wire: Value = self
            .client
            .poll_request_json_unresolved(
                "/worker/workflow-tasks/poll",
                protocol,
                &body,
                self.poll_timeout + Duration::from_secs(5),
                0,
            )
            .await?;
        let claim = workflow_hydration::HydrationClaim::from_poll(
            &wire,
            &self.worker_id,
            &self.client.namespace,
        )?;
        let (loaded, _) = workflow_hydration::HydrationClaim::protect(claim, &self.client, async {
            let pending = condition_input_order::read_claim(&wire["task"])?;
            self.client
                .resolve_runtime_payloads(
                    &mut wire,
                    "/worker/workflow-tasks/poll",
                    RequestProtocol::Worker(self.client.worker_protocol_version.as_str()),
                )
                .await?;
            let mut response: PollWorkflowTaskResponse = serde_json::from_value(wire.clone())?;
            let (snapshot, tracked) = if let Some(task) = response.task.as_mut() {
                let task_wire = &wire["task"];
                if task_wire.get("workflow_task_turn").is_some() {
                    let registration = registration.ok_or_else(|| {
                        invalid("tracked workflow claim requires acknowledged protocol 1.24")
                    })?;
                    let (history, snapshot) = self
                        .client
                        .load_tracked_history(task, task_wire, &self.worker_id)
                        .await?;
                    let replay = workflow_turn_replay::Replay::from_claim(
                        &history,
                        &registration.declared,
                        registration.flag_reader,
                    );
                    task.history_events = history.events;
                    task.next_history_page_token = None;
                    (
                        snapshot,
                        Some(workflow_turn_replay::Claim {
                            registration,
                            replay,
                        }),
                    )
                } else if self.client.sticky_cache.is_some() {
                    (
                        Some(
                            self.client
                                .load_sticky_history(task, task_wire, &self.worker_id)
                                .await?,
                        ),
                        None,
                    )
                } else {
                    self.client
                        .fetch_remaining_workflow_history(&self.worker_id, task)
                        .await?;
                    (None, None)
                }
            } else {
                (None, None)
            };
            Ok((response, snapshot, pending, tracked))
        })
        .await?;
        if loaded.0.task.is_some() {
            self.metrics.ready_age(
                "workflow",
                &self.task_queue,
                metrics::ready_age_from_poll(&wire),
            );
        }
        Ok(loaded)
    }

    pub(super) fn sticky_claim(
        &self,
        snapshot: Option<&StickySnapshot>,
        commands: &[Value],
    ) -> Result<Option<Value>> {
        let Some(snapshot) = snapshot else {
            return Ok(None);
        };
        let Some(cache) = &self.client.sticky_cache else {
            return Ok(None);
        };
        let mut cache = cache.lock().map_err(|_| Error::WorkflowStatePoisoned)?;
        if commands.iter().any(|command| {
            command["type"].as_str().is_some_and(|kind| {
                matches!(
                    kind,
                    "complete_workflow"
                        | "fail_workflow"
                        | "continue_as_new"
                        | "acknowledge_cancellation"
                )
            })
        }) {
            cache.discard(&snapshot.key);
            return Ok(None);
        }
        if !cache.remember(
            snapshot.key.clone(),
            &snapshot.history,
            snapshot.resume.clone(),
            Instant::now(),
        ) {
            return Ok(None);
        }
        cache.deliver(&snapshot.key, snapshot.delivered.clone());
        let metrics = cache.metrics(Instant::now());
        let mut claim = json!({"worker_id":self.worker_id,"workflow_id":snapshot.key.workflow_id,
            "run_id":snapshot.key.run_id,"build_id":snapshot.key.build_id,"ttl_seconds":cache.ttl_seconds(),
            "metrics":{"hit":metrics.hit,"miss":metrics.miss,"eviction":metrics.eviction,
                "forced_cold_replay":metrics.forced_cold_replay}});
        if self
            .client
            .sticky_history_suffix_supported
            .load(Ordering::Acquire)
        {
            // sticky_history_suffix v1: the Server sends the next suffix after exactly this sequence.
            if let Some(last) = snapshot
                .history
                .last()
                .and_then(|event| event["sequence"].as_u64())
            {
                claim["history_last_sequence"] = json!(last);
            }
        }
        Ok(Some(claim))
    }

    pub(super) fn discard_sticky_snapshot(&self, snapshot: Option<&StickySnapshot>) -> Result<()> {
        if let (Some(cache), Some(snapshot)) = (&self.client.sticky_cache, snapshot) {
            cache
                .lock()
                .map_err(|_| Error::WorkflowStatePoisoned)?
                .discard(&snapshot.key);
        }
        Ok(())
    }
}

impl Client {
    pub(super) async fn load_tracked_history(
        &self,
        task: &WorkflowTask,
        wire: &Value,
        worker_id: &str,
    ) -> Result<(
        tracked_history::TrackedWorkflowTaskHistory,
        Option<StickySnapshot>,
    )> {
        if task.lease_owner.as_deref() != Some(worker_id) {
            return Err(invalid(
                "tracked poll changed the worker's actual lease owner",
            ));
        }
        let after = wire["history_after_sequence"].as_u64().unwrap_or(0);
        let key = self
            .sticky_cache
            .as_ref()
            .map(|_| self.sticky_key(task))
            .transpose()?;
        let (prefix, delivered): (Vec<HistoryEvent>, _) =
            match (&self.sticky_cache, key.as_ref(), after) {
                (Some(cache), Some(key), after) if after > 0 => {
                    let mut cache = cache.lock().map_err(|_| Error::WorkflowStatePoisoned)?;
                    let prefix = cache
                        .lookup(key, Instant::now())
                        .map(|(history, _)| history);
                    match prefix {
                        Some(history) if history.len() as u64 == after => (
                            serde_json::from_value(Value::Array(history))?,
                            cache.delivered(key),
                        ),
                        _ => (Vec::new(), Vec::new()),
                    }
                }
                _ => (Vec::new(), Vec::new()),
            };
        let refresh_token = wire["history_refresh_page_token"]
            .as_str()
            .filter(|token| !token.is_empty())
            .unwrap_or("MA==");
        let mut refresh = (after > 0 && prefix.is_empty()).then_some(refresh_token);
        let mut history = self
            .tracked_workflow_task_history(wire, &prefix, refresh)
            .await?;
        if !prefix.is_empty() {
            // The pages after the cached prefix never resend its receipts (Server #1878).
            let (cached, events) = history.events.split_at_mut(prefix.len());
            if !sticky_signal_sequence::fill_current(cached, events, &delivered) {
                if let (Some(cache), Some(key)) = (self.sticky_cache.as_ref(), key.as_ref()) {
                    cache
                        .lock()
                        .map_err(|_| Error::WorkflowStatePoisoned)?
                        .discard(key);
                }
                refresh = Some(refresh_token);
                history = self
                    .tracked_workflow_task_history(wire, &[], refresh)
                    .await?;
            }
        }
        if let Some(cache) = self.sticky_cache.as_ref() {
            cache
                .lock()
                .map_err(|_| Error::WorkflowStatePoisoned)?
                .record_replay(after > 0 && refresh.is_none(), refresh.is_some());
        }
        let snapshot = key
            .map(|key| {
                serde_json::to_value(&history.events)
                    .and_then(serde_json::from_value)
                    .map(|events| StickySnapshot {
                        key,
                        history: events,
                        resume: None,
                        delivered: sticky_signal_sequence::delivered(wire),
                    })
            })
            .transpose()?;
        Ok((history, snapshot))
    }

    fn sticky_key(&self, task: &WorkflowTask) -> Result<CacheKey> {
        Ok(CacheKey {
            workflow_id: task
                .workflow_id
                .clone()
                .filter(|id| !id.is_empty())
                .ok_or_else(|| invalid("workflow ID is missing"))?,
            run_id: task
                .run_id
                .clone()
                .filter(|id| !id.is_empty())
                .ok_or_else(|| invalid("run ID is missing"))?,
            build_id: self
                .worker_build_id
                .clone()
                .unwrap_or_else(|| SDK_VERSION.into()),
        })
    }

    pub(super) fn reset_sticky_cache(&mut self) {
        self.sticky_cache = self.sticky_cache.as_ref().map(|cache| {
            // Only immutable, validated options are copied from a poisoned cache.
            let empty = cache
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .empty();
            Arc::new(Mutex::new(empty))
        });
    }

    pub(super) fn clear_sticky_cache(&self) -> Result<()> {
        if let Some(cache) = &self.sticky_cache {
            cache
                .lock()
                .map_err(|_| Error::WorkflowStatePoisoned)?
                .clear();
        }
        Ok(())
    }

    pub(super) async fn confirm_sticky_registration(
        &self,
        response: &Value,
        worker_id: &str,
        queue: &str,
        staged: Option<&workflow_turn_replay::Registration>,
    ) -> Result<()> {
        let accepted = response["registered"] == true
            && response["worker_id"].as_str() == Some(worker_id)
            && response["namespace"].as_str() == Some(self.namespace.as_str())
            && response["task_queue"].as_str() == Some(queue)
            && response["build_id"].as_str() == self.worker_build_id.as_deref()
            && response["protocol_version"]
                .as_str()
                .and_then(|version| version.strip_prefix("1."))
                .and_then(|minor| minor.parse::<u64>().ok())
                .is_some_and(|minor| minor >= 18)
            && response["capabilities"]
                .as_array()
                .is_some_and(|caps| caps.iter().any(|cap| cap == "sticky_execution"))
            && response["capability_manifest"]["sticky_execution"]["supported"] == true
            && response["server_capabilities"]["sticky_execution"]["supported"] == true;
        if accepted {
            let suffix = &response["server_capabilities"]["sticky_history_suffix"];
            self.sticky_history_suffix_supported.store(
                suffix["supported"] == true && suffix["version"] == 1,
                Ordering::Release,
            );
            return Ok(());
        }
        self.sticky_history_suffix_supported
            .store(false, Ordering::Release);
        self.clear_sticky_cache()?;
        let error = Error::WorkerLoop("sticky_registration_unconfirmed: Server must acknowledge this worker, namespace, queue, build and sticky capability".into());
        if response["registered"] == true && response["worker_id"].as_str() == Some(worker_id) {
            if let Err(deregistration) = self
                .deregister_workflow_registration(worker_id, staged)
                .await
            {
                return Err(Error::WorkerShutdown {
                    primary: Box::new(error),
                    deregistration: Box::new(deregistration),
                });
            }
        }
        Err(error)
    }

    pub(super) async fn load_sticky_history(
        &self,
        task: &mut WorkflowTask,
        wire: &Value,
        worker_id: &str,
    ) -> Result<StickySnapshot> {
        if task.lease_owner.as_deref() != Some(worker_id)
            || wire["workflow_task_attempt"].as_u64() != Some(task.workflow_task_attempt)
        {
            return Err(invalid("poll changed the worker's actual owner or attempt"));
        }
        let key = self.sticky_key(task)?;
        let inline: Vec<Value> =
            serde_json::from_value(serde_json::to_value(&task.history_events)?)?;
        let mode = wire["sticky_replay_mode"].as_str();
        let delivered = sticky_signal_sequence::delivered(wire);
        if let Some(after) = wire["history_after_sequence"]
            .as_u64()
            .filter(|after| *after > 0)
        {
            return self
                .load_sticky_suffix(task, wire, key, inline, mode, after)
                .await;
        }
        let cache = self
            .sticky_cache
            .as_ref()
            .ok_or_else(|| invalid("cache profile is disabled"))?;
        let cached = if mode == Some("sticky_hit_expected") {
            let mut cache = cache.lock().map_err(|_| Error::WorkflowStatePoisoned)?;
            cache
                .lookup(&key, Instant::now())
                .map(|(prefix, resume)| (prefix, resume, cache.delivered(&key)))
        } else {
            None
        };
        let last_sequence = wire
            .get("last_history_sequence")
            .or_else(|| wire.get("total_history_events"))
            .and_then(Value::as_u64);
        if let Some((prefix, resume, cached_delivery)) = cached {
            let overlap = inline.len().min(prefix.len());
            if complete_history(&inline)
                && inline[..overlap] == prefix[..overlap]
                && last_sequence.is_some_and(|last| last >= prefix.len() as u64)
            {
                let warmed = if let Some(cursor) = resume
                    .filter(|cursor| cursor.offset >= inline.len() && inline.len() < prefix.len())
                {
                    let tail = match self
                        .fetch_sticky_pages(task, Vec::new(), Some(cursor.token), cursor.offset)
                        .await
                    {
                        Ok(value) => Some(value),
                        Err(Error::Codec(_)) => None,
                        Err(Error::Http { status, body })
                            if status == reqwest::StatusCode::BAD_REQUEST
                                && serde_json::from_str::<Value>(&body).ok().is_some_and(
                                    |value| value["reason"] == "invalid_page_token",
                                ) =>
                        {
                            None
                        }
                        Err(error) => return Err(error),
                    };
                    tail.and_then(|(tail, resume)| {
                        let overlap = prefix.len() - cursor.offset;
                        if tail.get(..overlap) != Some(&prefix[cursor.offset..]) {
                            return None;
                        }
                        let mut history = prefix[..cursor.offset].to_vec();
                        // The tail never resends a cached receipt (Server #1878).
                        if !sticky_signal_sequence::fill_current(
                            &mut history,
                            &tail,
                            &cached_delivery,
                        ) {
                            return None;
                        }
                        history.extend(tail);
                        Some((history, resume))
                    })
                } else {
                    let next = task.next_history_page_token.clone();
                    let (history, resume) = self
                        .fetch_sticky_pages(task, inline.clone(), next, 0)
                        .await?;
                    (history.get(..prefix.len()) == Some(prefix.as_slice()))
                        .then_some((history, resume))
                };
                if let Some((history, resume)) = warmed.filter(|(history, _)| {
                    complete_history(history)
                        && last_sequence.is_some_and(|last| history.len() as u64 >= last)
                }) {
                    cache
                        .lock()
                        .map_err(|_| Error::WorkflowStatePoisoned)?
                        .record_replay(true, false);
                    task.history_events = serde_json::from_value(Value::Array(history.clone()))?;
                    task.next_history_page_token = None;
                    return Ok(StickySnapshot {
                        key,
                        history,
                        resume,
                        delivered,
                    });
                }
            }
            cache
                .lock()
                .map_err(|_| Error::WorkflowStatePoisoned)?
                .discard(&key);
        }
        cache
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?
            .record_replay(
                false,
                matches!(mode, Some("sticky_hit_expected" | "forced_cold_replay")),
            );
        let (seed, token) = if !complete_history(&inline)
            && matches!(mode, Some("sticky_hit_expected" | "forced_cold_replay"))
        {
            (Vec::new(), Some("MA==".into()))
        } else {
            (inline, task.next_history_page_token.clone())
        };
        let (history, resume) = self.fetch_sticky_pages(task, seed, token, 0).await?;
        if !complete_history(&history)
            || last_sequence.is_some_and(|last| (history.len() as u64) < last)
        {
            return Err(invalid("cold replay lacks complete canonical history"));
        }
        task.history_events = serde_json::from_value(Value::Array(history.clone()))?;
        task.next_history_page_token = None;
        Ok(StickySnapshot {
            key,
            history,
            resume,
            delivered,
        })
    }

    /// Replay a sticky_history_suffix v1 answer (server#1017) or refetch full history.
    ///
    /// A suffix is used only on a sticky hit whose cached history ends at exactly
    /// `after` and whose events run gap-free from `after + 1` to
    /// `history_last_sequence`. It is never treated as a complete history.
    async fn load_sticky_suffix(
        &self,
        task: &mut WorkflowTask,
        wire: &Value,
        key: CacheKey,
        mut suffix: Vec<Value>,
        mode: Option<&str>,
        after: u64,
    ) -> Result<StickySnapshot> {
        let cache = self
            .sticky_cache
            .as_ref()
            .ok_or_else(|| invalid("cache profile is disabled"))?;
        let last = wire["history_last_sequence"].as_u64();
        let delivered = sticky_signal_sequence::delivered(wire);
        let usable = self.sticky_history_suffix_supported.load(Ordering::Acquire)
            && mode == Some("sticky_hit_expected");
        if usable && suffix_continues(&suffix, after, None) {
            if let Some(next) = task.next_history_page_token.clone() {
                let offset =
                    usize::try_from(after).map_err(|_| invalid("suffix boundary is too large"))?;
                suffix = self
                    .fetch_sticky_pages(task, suffix, Some(next), offset)
                    .await?
                    .0;
            }
        }
        let cached = if usable {
            let mut cache = cache.lock().map_err(|_| Error::WorkflowStatePoisoned)?;
            cache
                .lookup(&key, Instant::now())
                .map(|(history, _)| (history, cache.delivered(&key)))
        } else {
            None
        };
        if let Some((mut history, cached_delivery)) = cached {
            if history.last().and_then(|event| event["sequence"].as_u64()) == Some(after)
                && last.is_some_and(|last| suffix_continues(&suffix, after, Some(last)))
                // The suffix never resends a cached receipt (Server #1878).
                && sticky_signal_sequence::fill_current(&mut history, &suffix, &cached_delivery)
            {
                history.extend(suffix);
                if complete_history(&history) {
                    cache
                        .lock()
                        .map_err(|_| Error::WorkflowStatePoisoned)?
                        .record_replay(true, false);
                    task.history_events = serde_json::from_value(Value::Array(history.clone()))?;
                    task.next_history_page_token = None;
                    return Ok(StickySnapshot {
                        key,
                        history,
                        resume: None,
                        delivered,
                    });
                }
            }
        }
        {
            let mut cache = cache.lock().map_err(|_| Error::WorkflowStatePoisoned)?;
            cache.discard(&key);
            cache.record_replay(false, true);
        }
        let (history, resume) = self
            .fetch_sticky_pages(task, Vec::new(), Some("MA==".into()), 0)
            .await?;
        if !complete_history(&history) || last.is_some_and(|last| (history.len() as u64) < last) {
            return Err(invalid("cold replay lacks complete canonical history"));
        }
        task.history_events = serde_json::from_value(Value::Array(history.clone()))?;
        task.next_history_page_token = None;
        Ok(StickySnapshot {
            key,
            history,
            resume,
            delivered,
        })
    }

    async fn fetch_sticky_pages(
        &self,
        task: &mut WorkflowTask,
        mut history: Vec<Value>,
        mut token: Option<String>,
        offset: usize,
    ) -> Result<(Vec<Value>, Option<ResumeCursor>)> {
        let mut seen = BTreeSet::new();
        let mut resume = None;
        while let Some(current) = token.take() {
            if current.is_empty() || !seen.insert(current.clone()) {
                return Err(invalid("history cursor did not advance"));
            }
            let body = json!({"lease_owner":task.lease_owner,"workflow_task_attempt":task.workflow_task_attempt,
                "next_history_page_token":current,"history_page_size":WORKFLOW_HISTORY_PAGE_SIZE});
            let page: Value = self
                .request_json(
                    reqwest::Method::POST,
                    &format!(
                        "/worker/workflow-tasks/{}/history",
                        percent_encode_path_segment(&task.task_id)
                    ),
                    RequestProtocol::DefaultWorker,
                    Some(&body),
                )
                .await?;
            if page["task_id"].as_str() != Some(task.task_id.as_str())
                || page["workflow_task_attempt"].as_u64() != Some(task.workflow_task_attempt)
            {
                return Err(invalid("history page changed the current task or attempt"));
            }
            let events = page["history_events"]
                .as_array()
                .ok_or_else(|| invalid("history page has no event array"))?;
            if events.len() > WORKFLOW_HISTORY_PAGE_SIZE
                || events.iter().enumerate().any(|(index, event)| {
                    !event.is_object()
                        || event["sequence"].as_u64()
                            != Some((offset + history.len() + index + 1) as u64)
                })
            {
                return Err(invalid("history page is oversized or not contiguous"));
            }
            token = match page.get("next_history_page_token") {
                Some(Value::Null) => None,
                Some(Value::String(next)) if !next.is_empty() && !events.is_empty() => {
                    Some(next.clone())
                }
                _ => return Err(invalid("history page has an invalid cursor or no progress")),
            };
            resume = Some(ResumeCursor {
                token: current,
                offset: offset + history.len(),
            });
            history.extend_from_slice(events);
            if token.is_none()
                && page["total_history_events"]
                    .as_u64()
                    .is_some_and(|total| ((offset + history.len()) as u64) < total)
            {
                return Err(invalid("final history page omitted advertised events"));
            }
            if let Some(total) = page["total_history_events"].as_u64() {
                task.total_history_events = Some(total);
            }
        }
        Ok((history, resume))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    type Request = (String, String, Value);
    async fn server(replies: Vec<(u16, Value)>) -> (String, tokio::task::JoinHandle<Vec<Request>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let handle = tokio::spawn(async move {
            let mut captured = Vec::new();
            for (status, body) in replies {
                let (mut stream, _) =
                    tokio::time::timeout(Duration::from_secs(5), listener.accept())
                        .await
                        .unwrap()
                        .unwrap();
                let mut bytes = Vec::new();
                let (header_end, length) = loop {
                    let mut buffer = [0; 4096];
                    let count = stream.read(&mut buffer).await.unwrap();
                    assert!(count > 0);
                    bytes.extend_from_slice(&buffer[..count]);
                    if let Some(offset) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
                        let header = String::from_utf8_lossy(&bytes[..offset]).to_ascii_lowercase();
                        let length = header
                            .lines()
                            .find_map(|line| line.strip_prefix("content-length: "))
                            .and_then(|value| value.parse::<usize>().ok())
                            .unwrap_or(0);
                        break (offset + 4, length);
                    }
                };
                while bytes.len() < header_end + length {
                    let mut buffer = [0; 4096];
                    let count = stream.read(&mut buffer).await.unwrap();
                    assert!(count > 0);
                    bytes.extend_from_slice(&buffer[..count]);
                }
                let headers = String::from_utf8_lossy(&bytes[..header_end]);
                let path = headers
                    .lines()
                    .next()
                    .unwrap()
                    .split_whitespace()
                    .nth(1)
                    .unwrap()
                    .to_owned();
                let protocol = headers
                    .lines()
                    .find_map(|line| {
                        line.to_ascii_lowercase()
                            .strip_prefix("x-durable-workflow-protocol-version: ")
                            .map(str::to_owned)
                    })
                    .unwrap_or_default();
                let request = if length == 0 {
                    Value::Null
                } else {
                    serde_json::from_slice(&bytes[header_end..header_end + length]).unwrap()
                };
                captured.push((path, protocol, request));
                let encoded = body.to_string();
                let response = format!("HTTP/1.1 {status} Test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{encoded}", encoded.len());
                stream.write_all(response.as_bytes()).await.unwrap();
            }
            captured
        });
        (url, handle)
    }

    fn history(count: usize) -> Vec<Value> {
        (1..=count).map(|sequence| json!({"event_type":if sequence == 1 {"WorkflowStarted"} else {"SideEffectRecorded"},
            "sequence":sequence,"payload":{"identity":sequence}})).collect()
    }

    fn staged_capabilities() -> Value {
        json!({
            "workflow_task_turns": {"supported": true, "minimum_protocol_version": "1.24"},
            "staged_workflow_patches": {"supported": true, "minimum_protocol_version": "1.24"},
        })
    }

    fn staged_registration(protocol: &str) -> Value {
        json!({
            "registered": true, "worker_id": "worker", "namespace": "default",
            "task_queue": "queue", "runtime": "rust", "protocol_version": protocol,
            "registration_token": "00000000000000000000000000000000",
            "server_capabilities": staged_capabilities(),
        })
    }

    fn staged_poll(turn: Value, events: Vec<Value>) -> Value {
        let mut task = wire(events.clone(), events.len(), "cold");
        task["history_events"] = Value::Array(events);
        task["last_history_sequence"] = task["total_history_events"].clone();
        task["workflow_task_turn"] = turn.clone();
        task["workflow_task_turns"] = json!([turn]);
        task["workflow_task_turn_inputs"] = json!([]);
        task["staged_workflow_patch_state"] = json!({
            "turn_sequence": task["workflow_task_turn"]["turn_sequence"],
            "states": {"pricing": "active"},
        });
        task["next_history_page_token"] = Value::Null;
        json!({"task": task, "protocol_version": "1.24"})
    }

    fn staged_observation() -> Value {
        json!({
            "workflow_id":"workflow", "run_id":"run", "workflow_type":"Test",
            "lease_owner":"worker", "payload_codec":"avro", "last_history_sequence":2,
            "history_events":[
                {"sequence":1,"event_type":"WorkflowStarted"},
                {"sequence":2,"event_type":"VersionMarkerRecorded","payload":{
                    "sequence":1,"change_id":"pricing","version":1,"min_supported":-1,
                    "max_supported":1,"staged_workflow_patch":true
                }},
            ],
            "workflow_task_turns":[
                {"turn_sequence":1,"history_start_sequence":1,"history_end_sequence":2},
            ],
            "workflow_task_turn_inputs":[],
        })
    }

    #[tokio::test]
    async fn managed_worker_releases_query_for_an_unsupported_staged_patch() {
        let mut task = staged_observation();
        task["query_task_id"] = json!("query");
        task["query_task_attempt"] = json!(4);
        task["query_name"] = json!("pricing");
        let (url, requests) = server(vec![
            (200, json!({"task": task})),
            (
                200,
                json!({"query_task_id":"query","query_task_attempt":4,
                "outcome":"released","reason":"unsupported_workflow_patch","recorded":true}),
            ),
        ])
        .await;
        let worker = Worker::new(Client::new(url).unwrap(), "queue").worker_id("worker");
        *worker.staged_registration.lock().unwrap() = workflow_turn_replay::Registration::confirm(
            &staged_registration("1.24"),
            "worker",
            "default",
            "queue",
            Arc::default(),
            false,
        )
        .unwrap();
        assert!(matches!(
            worker.poll_query_once().await.unwrap(),
            ManagedPollOutcome::Handled
        ));
        let requests = requests.await.unwrap();
        assert_eq!(requests[1].0, "/api/worker/query-tasks/query/fail");
        assert_eq!(requests[1].2["query_task_attempt"], 4);
        assert_eq!(
            requests[1].2["failure"]["reason"],
            "unsupported_workflow_patch"
        );
        assert_eq!(requests[1].2["failure"]["change_id"], "pricing");
        assert!(requests[1].2["registration_token"].is_string());
    }

    #[tokio::test]
    async fn managed_worker_attests_a_tracked_update_validation_approval() {
        let mut task = staged_observation();
        task["update_validation_task_id"] = json!("validation");
        task["update_validation_attempt"] = json!(5);
        task["update_name"] = json!("save");
        task["update_arguments"] = encode_value_envelope(&json!([]), DEFAULT_CODEC).unwrap();
        let (url, requests) = server(vec![(
            200,
            json!({"update_validation_task_id":"validation","update_validation_attempt":5,
                "outcome":"approved","recorded":true}),
        )])
        .await;
        let mut worker = Worker::new(Client::new(url).unwrap(), "queue").worker_id("worker");
        *worker.staged_registration.lock().unwrap() = workflow_turn_replay::Registration::confirm(
            &staged_registration("1.24"),
            "worker",
            "default",
            "queue",
            Arc::new(BTreeSet::from(["pricing".to_owned()])),
            false,
        )
        .unwrap();
        worker.register_workflow("Test", |_, _| async { Ok(json!(null)) });
        worker.register_update("Test", "save", |_, _| async { Ok(json!(null)) });
        worker.register_update_validator("Test", "save", |_, _| Ok(()));
        worker.execute_update_validation_task(task).await;
        let requests = requests.await.unwrap();
        assert_eq!(
            requests[0].0,
            "/api/worker/update-validation-tasks/validation/approve"
        );
        assert_eq!(requests[0].2["update_validation_attempt"], 5);
        assert!(requests[0].2["registration_token"].is_string());
    }

    #[tokio::test]
    async fn managed_worker_negotiates_tracks_and_completes_at_protocol_124() {
        let turn =
            json!({"turn_sequence": 1, "history_start_sequence": 1, "history_end_sequence": null});
        let mut poll = staged_poll(turn.clone(), history(1));
        poll["task"]["workflow_task_turns"] = json!([]);
        poll["task"]["next_history_page_token"] = json!("turns-page");
        let next = json!({
            "task_id": "task-now", "workflow_task_attempt": 7, "last_history_sequence": 1,
            "history_events": [], "workflow_task_turns": [turn], "workflow_task_turn_inputs": [],
            "next_history_page_token": null,
        });
        let heartbeat = json!({
            "task_id": "task-now", "workflow_task_attempt": 7, "lease_owner": "worker",
            "renewed": true, "reason": null, "task_status": "leased", "run_status": "running",
            "lease_expires_at": "2099-01-01T00:00:00Z",
        });
        let (url, requests) = server(vec![
            (
                200,
                json!({"worker_protocol": {"server_capabilities": staged_capabilities()}}),
            ),
            (200, staged_registration("1.24")),
            (200, poll),
            (200, heartbeat.clone()),
            (200, next),
            (200, heartbeat),
            (200, json!({})),
            (
                200,
                json!({"recorded":true,"workflow_task_attempt":7,"outcome":"completed"}),
            ),
        ])
        .await;
        let mut worker = Worker::new(Client::new(url).unwrap(), "queue")
            .worker_id("worker")
            .supported_patch_ids(&["pricing"])
            .unwrap();
        worker.register_workflow("Test", |ctx, _| async move {
            Ok(json!(ctx.patched("pricing")?))
        });
        worker.register().await.unwrap();
        assert!(matches!(
            worker.poll_workflow_once_reserved().await.unwrap(),
            ManagedPollOutcome::Handled
        ));
        let requests = requests.await.unwrap();
        assert_eq!(requests[1].0, "/api/worker/register");
        assert_eq!(requests[1].1, "1.20");
        assert_eq!(requests[1].2["supported_patch_ids"], json!(["pricing"]));
        assert_eq!(requests[2].1, "1.24");
        let history = requests
            .iter()
            .find(|(path, _, _)| path.ends_with("/history"))
            .unwrap();
        assert_eq!(history.1, "1.24");
        assert_eq!(history.2["next_history_page_token"], "turns-page");
        let complete = requests
            .iter()
            .find(|(path, _, _)| path.ends_with("/complete"))
            .unwrap();
        assert_eq!(complete.1, "1.24");
        assert_eq!(complete.2["commands"][0]["change_id"], "pricing");
        assert_eq!(complete.2["commands"][0]["version"], 1);
        assert_eq!(complete.2["commands"][1]["type"], "complete_workflow");
    }

    #[tokio::test]
    async fn cooperative_worker_replays_a_staged_prefix_and_scope_in_one_claim() {
        use sha2::{Digest, Sha256};

        let turn =
            json!({"turn_sequence":1,"history_start_sequence":1,"history_end_sequence":null});
        let start = json!({
            "id":"start", "sequence":1, "event_type":"WorkflowStarted",
            "namespace":"default", "payload":{},
        });
        let marker = json!({
            "id":"marker", "sequence":2, "event_type":"VersionMarkerRecorded",
            "namespace":"default", "payload":{"sequence":1, "change_id":"pricing",
                "version":1, "min_supported":-1, "max_supported":1, "staged_workflow_patch":true},
        });
        let opening = json!({
            "id":"opening", "sequence":3, "event_type":"CancellationScopeOpened",
            "namespace":"default", "payload":{"schema":"durable-workflow.cancellation-scope/v1",
                "workflow_run_id":"run", "sequence":2, "scope_id":"scope", "parent_scope_id":"root",
                "shield_parent":false},
        });
        let history = |events: Vec<Value>| {
            json!({
                "task_id":"task-now", "workflow_task_attempt":7, "last_history_sequence":events.len(),
                "history_events":events, "workflow_task_turns":[turn],
                "workflow_task_turn_inputs":[], "next_history_page_token":null,
            })
        };
        let command = r#"[{"change_id":"pricing","max_supported":1,"min_supported":-1,"type":"record_version_marker","version":1}]"#;
        let fingerprint = format!("{:x}", Sha256::digest(command.as_bytes()));
        let checkpoint = json!({
            "checkpointed":true, "duplicate":false, "reason":null, "task_id":"task-now",
            "workflow_run_id":"run", "workflow_task_attempt":7, "lease_owner":"worker",
            "checkpoint_id":"rust-version-prefix-1", "start_sequence":1, "next_sequence":2,
            "fingerprint":fingerprint, "created_task_ids":[], "history_refresh_page_token":"cut-two",
        });
        let open = json!({
            "task_id":"task-now", "workflow_run_id":"run", "lease_owner":"worker",
            "workflow_task_attempt":7, "sequence":2, "scope_id":"scope", "parent_scope_id":"root",
            "shield_parent":false, "opened":true, "duplicate":false, "claim_released":false,
            "created_task_ids":[], "reason":null, "history_event_id":"opening",
            "history_refresh_page_token":"cut-three",
        });
        for invalid_cut in [false, true] {
            let mut after_checkpoint = history(vec![start.clone(), marker.clone()]);
            if invalid_cut {
                after_checkpoint["workflow_task_attempt"] = json!(8);
            }
            let mut responses = vec![
                (200, staged_poll(turn.clone(), vec![start.clone()])),
                (200, checkpoint.clone()),
                (200, after_checkpoint),
            ];
            if !invalid_cut {
                responses.extend([
                    (200, open.clone()),
                    (
                        200,
                        history(vec![start.clone(), marker.clone(), opening.clone()]),
                    ),
                    (200, json!({})),
                    (
                        200,
                        json!({"recorded":true,"workflow_task_attempt":7,"outcome":"completed"}),
                    ),
                ]);
            }
            let (url, requests) = server(responses).await;
            let mut worker = Worker::new(Client::new(url).unwrap(), "queue")
                .worker_id("worker")
                .cooperative_cancellation(true)
                .candidate_cancellation_scope_authoring(true);
            *worker.staged_registration.lock().unwrap() =
                workflow_turn_replay::Registration::confirm(
                    &staged_registration("1.24"),
                    "worker",
                    "default",
                    "queue",
                    Arc::new(BTreeSet::from(["pricing".to_owned()])),
                    false,
                )
                .unwrap();
            worker.register_workflow("Test", |ctx, _| async move {
                assert!(ctx.patched("pricing")?);
                ctx.cancellation_scope(false, |_| async { Ok(json!("active")) })
                    .await
            });
            let result = worker.poll_cooperative_workflow_once().await;
            let requests = requests.await.unwrap();
            assert_eq!(
                result.is_err(),
                invalid_cut,
                "{result:?}, requests: {:?}",
                requests
                    .iter()
                    .map(|request| &request.0)
                    .collect::<Vec<_>>()
            );
            assert_eq!(requests[0].1, "1.24");
            assert!(requests[1].0.ends_with("/cancellation-scopes/checkpoint"));
            assert_eq!(requests[1].1, "1.24");
            assert_eq!(
                requests[1].2["commands"],
                serde_json::from_str::<Value>(command).unwrap()
            );
            assert_eq!(requests[2].1, "1.24");
            assert_eq!(requests[2].2["next_history_page_token"], "cut-two");
            assert_eq!(requests[2].2["workflow_task_attempt"], 7);
            if !invalid_cut {
                assert!(requests[3].0.ends_with("/cancellation-scopes/open"));
                assert_eq!(requests[4].1, "1.24");
                assert_eq!(requests[4].2["next_history_page_token"], "cut-three");
                assert!(requests[5].0.ends_with("/cluster/info"));
                assert!(requests[6].0.ends_with("/complete"));
                assert_eq!(requests[6].1, "1.24");
                assert_eq!(requests[6].2["commands"].as_array().unwrap().len(), 1);
                assert_eq!(requests[6].2["commands"][0]["type"], "complete_workflow");
            }
        }
    }

    const FLAG: &str = "rust.fixture-future-order";

    fn reader_capabilities() -> Value {
        let mut capabilities = staged_capabilities();
        capabilities["sdk_behavior_flags_reader"] = crate::sdk_behavior_flags::descriptor();
        capabilities
    }

    fn reader_registration() -> Value {
        let mut registration = staged_registration("1.24");
        registration["server_capabilities"] = reader_capabilities();
        registration
    }

    /// Turn 1 (sequences 1-2) recorded `FLAG`; turn 2 starts at sequence 3.
    fn flagged_events() -> Vec<Value> {
        let mut events = history(1);
        events.push(json!({
            "event_type": crate::sdk_behavior_flags::ACTIVATED, "sequence": 2,
            "payload": {"schema_version": 1, "turn_sequence": 1,
                "effective_history_sequence": 2, "added_sdk_behavior_flags": [FLAG]},
        }));
        events
            .push(json!({"event_type":"SideEffectRecorded","sequence":3,"payload":{"identity":3}}));
        events
    }

    fn flagged_turns() -> (Value, Value) {
        (
            json!({"turn_sequence": 1, "history_start_sequence": 1, "history_end_sequence": 2}),
            json!({"turn_sequence": 2, "history_start_sequence": 3, "history_end_sequence": null}),
        )
    }

    fn flagged_poll() -> Value {
        let (first, next) = flagged_turns();
        let mut poll = staged_poll(next.clone(), flagged_events());
        poll["task"]["workflow_task_turns"] = json!([first, next]);
        poll["task"]["staged_workflow_patch_state"]["states"] = json!({});
        poll["task"]["effective_sdk_behavior_flags"] = json!([FLAG]);
        poll
    }

    fn flagged_observation() -> Value {
        let (first, next) = flagged_turns();
        json!({
            "workflow_id":"workflow", "run_id":"run", "workflow_type":"Test",
            "lease_owner":"worker", "payload_codec":"avro", "last_history_sequence":3,
            "history_events": flagged_events(),
            "workflow_task_turns": [first, next],
            "workflow_task_turn_inputs": [],
        })
    }

    fn reader_worker(url: String) -> Worker {
        let mut worker = Worker::new(Client::new(url).unwrap(), "queue")
            .worker_id("worker")
            .supported_patch_ids(&[])
            .unwrap();
        worker.register_workflow("Test", |_, _| async move {
            panic!("a flagged claim reached the workflow")
        });
        worker
    }

    #[tokio::test]
    async fn managed_worker_offers_the_flag_reader_with_the_turn_profile() {
        let (url, requests) = server(vec![
            (
                200,
                json!({"worker_protocol": {"server_capabilities": reader_capabilities()}}),
            ),
            (200, reader_registration()),
        ])
        .await;
        reader_worker(url).register().await.unwrap();
        let requests = requests.await.unwrap();
        assert_eq!(requests[1].0, "/api/worker/register");
        let manifest = &requests[1].2["capability_manifest"];
        assert_eq!(
            manifest["sdk_behavior_flags_reader"],
            json!({"supported": true, "minimum_protocol_version": "1.24"})
        );
        assert!(manifest.get("workflow_task_turns").is_some());

        // Discovery that lacks the reader gets no offer.
        let (url, requests) = server(vec![
            (
                200,
                json!({"worker_protocol": {"server_capabilities": staged_capabilities()}}),
            ),
            (200, staged_registration("1.24")),
        ])
        .await;
        reader_worker(url).register().await.unwrap();
        let requests = requests.await.unwrap();
        assert!(requests[1].2["capability_manifest"]
            .get("sdk_behavior_flags_reader")
            .is_none());
    }

    #[tokio::test]
    async fn managed_worker_does_not_offer_the_flag_reader_without_the_turn_profile() {
        let (url, requests) = server(vec![(
            200,
            json!({"registered":true,"worker_id":"worker","protocol_version":"1.20"}),
        )])
        .await;
        let mut worker = Worker::new(Client::new(url).unwrap(), "queue").worker_id("worker");
        worker.register_workflow("Test", |_, _| async move { Ok(json!(null)) });
        worker.register().await.unwrap();
        let requests = requests.await.unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].0, "/api/worker/register");
        let manifest = &requests[0].2["capability_manifest"];
        assert!(manifest.get("sdk_behavior_flags_reader").is_none());
        assert!(manifest.get("workflow_task_turns").is_none());
    }

    #[tokio::test]
    async fn managed_worker_fails_registration_when_the_reader_is_not_acknowledged() {
        let (url, requests) = server(vec![
            (
                200,
                json!({"worker_protocol": {"server_capabilities": reader_capabilities()}}),
            ),
            (200, staged_registration("1.24")),
        ])
        .await;
        let error = reader_worker(url).register().await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("sdk_behavior_flags_reader_registration_mismatch"),
            "{error}"
        );
        assert_eq!(requests.await.unwrap().len(), 2);
    }

    async fn release_flagged_claim(
        receipt: Value,
    ) -> (Result<ManagedPollOutcome>, Vec<(String, String, Value)>) {
        let (url, requests) = server(vec![
            (
                200,
                json!({"worker_protocol": {"server_capabilities": reader_capabilities()}}),
            ),
            (200, reader_registration()),
            (200, flagged_poll()),
            (200, receipt),
        ])
        .await;
        let worker = reader_worker(url);
        worker.register().await.unwrap();
        let outcome = worker.poll_workflow_once_reserved().await;
        (outcome, requests.await.unwrap())
    }

    #[tokio::test]
    async fn managed_worker_releases_an_unknown_flag_before_running_user_code() {
        let (outcome, requests) = release_flagged_claim(json!({
            "task_id":"task-now", "run_id":"run", "workflow_task_attempt":7,
            "outcome":"released", "recorded":true, "reason":"unsupported_sdk_behavior_flag",
        }))
        .await;
        assert!(matches!(outcome.unwrap(), ManagedPollOutcome::Handled));
        assert_eq!(requests.len(), 4);
        assert_eq!(requests[3].0, "/api/worker/workflow-tasks/task-now/fail");
        assert_eq!(requests[3].1, "1.24");
        let body = requests[3].2.as_object().unwrap();
        let mut keys: Vec<&str> = body.keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            [
                "lease_owner",
                "registration_token",
                "sdk_behavior_flag_incompatibility",
                "workflow_task_attempt",
            ]
        );
        assert_eq!(body["lease_owner"], "worker");
        assert_eq!(body["workflow_task_attempt"], 7);
        assert_eq!(
            body["registration_token"],
            "00000000000000000000000000000000"
        );
        assert_eq!(
            body["sdk_behavior_flag_incompatibility"],
            json!({"flag_id": FLAG, "turn_sequence": 2})
        );
    }

    #[tokio::test]
    async fn an_unconfirmed_flag_release_is_not_a_task_failure() {
        for receipt in [
            json!({"task_id":"task-now", "run_id":"run", "workflow_task_attempt":7,
                "outcome":"released", "recorded":true, "reason":"unsupported_workflow_patch"}),
            json!({"task_id":"task-now", "run_id":"run", "workflow_task_attempt":7,
                "outcome":"failed", "recorded":true, "reason":"unsupported_sdk_behavior_flag"}),
            json!({"task_id":"task-now", "run_id":"run", "workflow_task_attempt":7,
                "outcome":"released", "recorded":false, "reason":"unsupported_sdk_behavior_flag"}),
            json!({"task_id":"other", "run_id":"run", "workflow_task_attempt":7,
                "outcome":"released", "recorded":true, "reason":"unsupported_sdk_behavior_flag"}),
        ] {
            let (outcome, requests) = release_flagged_claim(receipt.clone()).await;
            let error = outcome
                .err()
                .unwrap_or_else(|| panic!("{receipt} was accepted"));
            assert!(
                error
                    .to_string()
                    .contains("invalid unsupported_sdk_behavior_flag workflow release receipt"),
                "{error}"
            );
            // One release request, and no ordinary failure report follows it.
            assert_eq!(requests.len(), 4);
            assert!(requests[3].2.get("failure").is_none());
        }
    }

    #[tokio::test]
    async fn managed_worker_refuses_a_query_on_an_unknown_flag() {
        let mut task = flagged_observation();
        task["query_task_id"] = json!("query");
        task["query_task_attempt"] = json!(4);
        task["query_name"] = json!("status");
        let (url, requests) = server(vec![
            (200, json!({"task": task})),
            (
                200,
                json!({"query_task_id":"query","query_task_attempt":4,
                "outcome":"failed","recorded":true}),
            ),
        ])
        .await;
        let mut worker = Worker::new(Client::new(url).unwrap(), "queue").worker_id("worker");
        worker.register_workflow("Test", |_, _| async move {
            panic!("a flagged query reached the workflow")
        });
        *worker.staged_registration.lock().unwrap() = workflow_turn_replay::Registration::confirm(
            &reader_registration(),
            "worker",
            "default",
            "queue",
            Arc::default(),
            true,
        )
        .unwrap();
        assert!(matches!(
            worker.poll_query_once().await.unwrap(),
            ManagedPollOutcome::Handled
        ));
        let requests = requests.await.unwrap();
        assert_eq!(requests[1].0, "/api/worker/query-tasks/query/fail");
        let failure = &requests[1].2["failure"];
        assert_eq!(failure["reason"], "unsupported_sdk_behavior_flag");
        assert!(failure["message"].as_str().unwrap().contains(FLAG));
    }

    #[tokio::test]
    async fn managed_worker_rejects_an_update_on_an_unknown_flag() {
        let mut task = flagged_observation();
        task["update_validation_task_id"] = json!("validation");
        task["update_validation_attempt"] = json!(5);
        task["update_name"] = json!("save");
        task["update_arguments"] = encode_value_envelope(&json!([]), DEFAULT_CODEC).unwrap();
        let (url, requests) = server(vec![(
            200,
            json!({"update_validation_task_id":"validation","update_validation_attempt":5,
                "outcome":"rejected","recorded":true}),
        )])
        .await;
        let mut worker = Worker::new(Client::new(url).unwrap(), "queue").worker_id("worker");
        *worker.staged_registration.lock().unwrap() = workflow_turn_replay::Registration::confirm(
            &reader_registration(),
            "worker",
            "default",
            "queue",
            Arc::default(),
            true,
        )
        .unwrap();
        worker.register_workflow("Test", |_, _| async { Ok(json!(null)) });
        worker.register_update("Test", "save", |_, _| async { Ok(json!(null)) });
        worker.register_update_validator("Test", "save", |_, _| {
            panic!("a flagged update reached the validator")
        });
        worker.execute_update_validation_task(task).await;
        let requests = requests.await.unwrap();
        assert_eq!(
            requests[0].0,
            "/api/worker/update-validation-tasks/validation/reject"
        );
        let failure = &requests[0].2["failure"];
        assert_eq!(
            failure["reason"], "unsupported_sdk_behavior_flag",
            "{failure}"
        );
        assert!(requests[0].2["registration_token"].is_string());
    }

    #[tokio::test]
    async fn managed_worker_releases_unknown_patch_before_running_user_code() {
        let first =
            json!({"turn_sequence": 1, "history_start_sequence": 1, "history_end_sequence": 2});
        let next =
            json!({"turn_sequence": 2, "history_start_sequence": 2, "history_end_sequence": null});
        let mut events = history(1);
        events.push(json!({
            "event_type": "VersionMarkerRecorded", "sequence": 2,
            "payload":{"sequence":1, "change_id":"pricing", "version":1,
                       "min_supported":-1, "max_supported":1, "staged_workflow_patch":true},
        }));
        let mut poll = staged_poll(next.clone(), events);
        poll["task"]["workflow_task_turns"] = json!([first, next]);
        poll["task"]["staged_workflow_patch_state"]["states"] = json!({"pricing":"unready"});
        let (url, requests) = server(vec![
            (
                200,
                json!({"worker_protocol": {"server_capabilities": staged_capabilities()}}),
            ),
            (200, staged_registration("1.24")),
            (200, poll),
            (
                200,
                json!({
                    "task_id":"task-now", "run_id":"run", "workflow_task_attempt":7,
                    "outcome":"released", "recorded":true, "reason":"unsupported_workflow_patch",
                }),
            ),
        ])
        .await;
        let mut worker = Worker::new(Client::new(url).unwrap(), "queue")
            .worker_id("worker")
            .supported_patch_ids(&[])
            .unwrap();
        worker.register_workflow("Test", |_, _| async move {
            panic!("unsupported patch reached the workflow")
        });
        worker.register().await.unwrap();
        assert!(matches!(
            worker.poll_workflow_once_reserved().await.unwrap(),
            ManagedPollOutcome::Handled
        ));
        let requests = requests.await.unwrap();
        assert_eq!(requests[3].0, "/api/worker/workflow-tasks/task-now/fail");
        assert_eq!(requests[3].1, "1.24");
        let body = &requests[3].2;
        assert!(body["registration_token"]
            .as_str()
            .is_some_and(|token| token.len() == 32));
        assert_eq!(body["workflow_task_attempt"], 7);
        assert_eq!(body["lease_owner"], "worker");
        assert_eq!(body["failure"]["change_id"], "pricing");
        assert_eq!(body["failure"]["recorded_version"], 1);
        assert_eq!(body["failure"]["reason"], "unsupported_workflow_patch");
    }

    #[tokio::test]
    async fn managed_worker_falls_back_when_the_staged_offer_is_declined() {
        let mut task = wire(history(1), 1, "cold");
        task["next_history_page_token"] = Value::Null;
        let (url, requests) = server(vec![
            (
                200,
                json!({"worker_protocol": {"server_capabilities": staged_capabilities()}}),
            ),
            (200, staged_registration("1.20")),
            (
                200,
                json!({"registered":true,"worker_id":"worker","protocol_version":"1.20"}),
            ),
            (200, json!({"task": task, "protocol_version":"1.20"})),
            (200, json!({})),
            (
                200,
                json!({"recorded":true,"workflow_task_attempt":7,"outcome":"completed"}),
            ),
        ])
        .await;
        let mut worker = Worker::new(Client::new(url).unwrap(), "queue")
            .worker_id("worker")
            .supported_patch_ids(&["pricing"])
            .unwrap();
        worker.register_workflow("Test", |ctx, _| async move {
            assert!(!ctx.patched("pricing")?);
            Ok(json!("legacy"))
        });
        worker.register().await.unwrap();
        assert!(matches!(
            worker.poll_workflow_once_reserved().await.unwrap(),
            ManagedPollOutcome::Handled
        ));
        let requests = requests.await.unwrap();
        assert_eq!(requests[1].2["supported_patch_ids"], json!(["pricing"]));
        assert_eq!(
            requests[1].2["capability_manifest"]["grouped_workflow_turn_inputs"],
            json!({"supported":true,"minimum_protocol_version":"1.24"})
        );
        assert!(requests[2].2.get("supported_patch_ids").is_none());
        assert!(requests[2].2["capability_manifest"]
            .get("workflow_task_turns")
            .is_none());
        assert!(requests[2].2["capability_manifest"]
            .get("grouped_workflow_turn_inputs")
            .is_none());
        assert_eq!(requests[3].1, "1.20");
        let commands = requests.last().unwrap().2["commands"].as_array().unwrap();
        assert_eq!(commands.len(), 1);
        assert_eq!(commands[0]["type"], "complete_workflow");
    }

    fn wire(inline: Vec<Value>, total: usize, mode: &str) -> Value {
        json!({"task_id":"task-now","workflow_id":"workflow","run_id":"run","workflow_type":"Test",
            "workflow_task_attempt":7,"lease_owner":"worker","payload_codec":"avro",
            "history_events":inline,"total_history_events":total,"next_history_page_token":"inline:500",
            "sticky_replay_mode":mode})
    }
    fn page(events: Vec<Value>, next: Option<&str>) -> Value {
        let total = if next.is_some() {
            1002
        } else {
            events
                .last()
                .and_then(|event| event["sequence"].as_u64())
                .unwrap_or(1002)
        };
        json!({"task_id":"task-now","workflow_task_attempt":7,"history_events":events,
            "total_history_events":total,"next_history_page_token":next})
    }
    fn worker(url: String, bytes: usize) -> Worker {
        Worker::new(Client::new(url).unwrap(), "queue")
            .worker_id("worker")
            .sticky_cache(StickyCacheOptions::new(2).max_history_bytes(bytes))
            .unwrap()
    }
    fn key() -> CacheKey {
        CacheKey {
            workflow_id: "workflow".into(),
            run_id: "run".into(),
            build_id: SDK_VERSION.into(),
        }
    }
    fn remember(worker: &Worker, prefix: Vec<Value>) {
        assert!(worker
            .client
            .sticky_cache
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .remember(
                key(),
                &prefix,
                Some(ResumeCursor {
                    token: "resume:1000".into(),
                    offset: 1000
                }),
                Instant::now()
            ));
    }

    #[tokio::test]
    async fn warm_reuse_fetches_only_tail_with_the_current_lease() {
        let authoritative = history(1002);
        let (url, requests) = server(vec![(200, page(authoritative[1000..].to_vec(), None))]).await;
        let worker = worker(url, 1_000_000);
        remember(&worker, authoritative[..1001].to_vec());
        let wire = wire(authoritative[..500].to_vec(), 1002, "sticky_hit_expected");
        let mut task = serde_json::from_value(wire.clone()).unwrap();
        let snapshot = worker
            .client
            .load_sticky_history(&mut task, &wire, "worker")
            .await
            .unwrap();
        assert_eq!(snapshot.history, authoritative);
        assert_eq!(snapshot.resume.unwrap().offset, 1000);
        assert_eq!(task.history_events.len(), 1002);
        assert_eq!(worker.sticky_cache_metrics().unwrap().hit, 1);
        let requests = requests.await.unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].0, "/api/worker/workflow-tasks/task-now/history");
        assert_eq!(requests[0].2["workflow_task_attempt"], 7);
        assert_eq!(requests[0].2["lease_owner"], "worker");
        assert_eq!(requests[0].2["next_history_page_token"], "resume:1000");
    }

    #[tokio::test]
    async fn stale_cursor_falls_back_to_full_current_claim_history() {
        let authoritative = history(1002);
        let (url, requests) = server(vec![
            (400, json!({"reason":"invalid_page_token"})),
            (
                200,
                page(authoritative[500..1000].to_vec(), Some("cold:1000")),
            ),
            (200, page(authoritative[1000..].to_vec(), None)),
        ])
        .await;
        let worker = worker(url, 1_000_000);
        remember(&worker, authoritative[..1001].to_vec());
        let wire = wire(authoritative[..500].to_vec(), 1002, "sticky_hit_expected");
        let mut task = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(
            worker
                .client
                .load_sticky_history(&mut task, &wire, "worker")
                .await
                .unwrap()
                .history,
            authoritative
        );
        let metrics = worker.sticky_cache_metrics().unwrap();
        assert_eq!(metrics.hit, 0);
        assert_eq!(metrics.miss, 1);
        assert_eq!(metrics.forced_cold_replay, 1);
        let requests = requests.await.unwrap();
        assert_eq!(
            requests
                .iter()
                .map(|request| request.2["next_history_page_token"].as_str().unwrap())
                .collect::<Vec<_>>(),
            vec!["resume:1000", "inline:500", "cold:1000"]
        );
    }

    #[tokio::test]
    async fn incomplete_inline_hint_forces_canonical_start_cursor() {
        let authoritative = history(7);
        let (url, requests) = server(vec![(200, page(authoritative.clone(), None))]).await;
        let worker = worker(url, 1_000_000);
        let wire = wire(authoritative[5..].to_vec(), 7, "forced_cold_replay");
        let mut task = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(
            worker
                .client
                .load_sticky_history(&mut task, &wire, "worker")
                .await
                .unwrap()
                .history,
            authoritative
        );
        assert_eq!(
            requests.await.unwrap()[0].2["next_history_page_token"],
            "MA=="
        );
    }

    #[tokio::test]
    async fn lost_lease_propagates_without_a_fallback_read_or_hit() {
        let authoritative = history(1002);
        let (url, requests) = server(vec![(409, json!({"reason":"lease_expired"}))]).await;
        let worker = worker(url, 1_000_000);
        remember(&worker, authoritative[..1001].to_vec());
        let wire = wire(authoritative[..500].to_vec(), 1002, "sticky_hit_expected");
        let mut task = serde_json::from_value(wire.clone()).unwrap();
        assert!(matches!(
            worker
                .client
                .load_sticky_history(&mut task, &wire, "worker")
                .await,
            Err(Error::Http {
                status: reqwest::StatusCode::CONFLICT,
                ..
            })
        ));
        assert_eq!(requests.await.unwrap().len(), 1);
        assert_eq!(worker.sticky_cache_metrics().unwrap().hit, 0);
    }

    #[tokio::test]
    async fn wrong_history_attempt_is_never_replayed() {
        let authoritative = history(1002);
        let mut wrong = page(authoritative[500..1000].to_vec(), None);
        wrong["workflow_task_attempt"] = json!(8);
        let (url, requests) = server(vec![(200, wrong)]).await;
        let worker = worker(url, 1_000_000);
        let wire = wire(authoritative[..500].to_vec(), 1002, "cold_replay");
        let mut task = serde_json::from_value(wire.clone()).unwrap();
        assert!(matches!(
            worker
                .client
                .load_sticky_history(&mut task, &wire, "worker")
                .await,
            Err(Error::Codec(_))
        ));
        assert_eq!(requests.await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn successful_final_page_cannot_omit_advertised_events() {
        let authoritative = history(1002);
        let mut incomplete = page(authoritative[500..1000].to_vec(), None);
        incomplete["total_history_events"] = json!(1002);
        let (url, requests) = server(vec![(200, incomplete)]).await;
        let worker = worker(url, 1_000_000);
        let wire = wire(authoritative[..500].to_vec(), 1002, "cold_replay");
        let mut task = serde_json::from_value(wire.clone()).unwrap();
        assert!(
            matches!(worker.client.load_sticky_history(&mut task, &wire, "worker").await,
            Err(Error::Codec(message)) if message.contains("omitted advertised events"))
        );
        assert_eq!(requests.await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn completion_claim_uses_affinity_protocol_with_older_command_minimum() {
        let (url, requests) = server(vec![(200, json!({})), (200, json!({"recorded":true}))]).await;
        let worker = worker(url, 1_000_000);
        let snapshot = StickySnapshot {
            key: key(),
            history: history(2),
            resume: None,
            delivered: Vec::new(),
        };
        let entries = encode_typed_envelope(
            &AvroValue::from_serialize(&json!({"status":"waiting"})).unwrap(),
            DEFAULT_CODEC,
        )
        .unwrap();
        let commands = vec![json!({"type":"upsert_memo","entries":entries})];
        let claim = worker.sticky_claim(Some(&snapshot), &commands).unwrap();
        worker
            .client
            .complete_workflow_task_with_message_streams(
                "task-now",
                "worker",
                7,
                commands,
                None,
                Vec::new(),
                Vec::new(),
                claim,
                None,
            )
            .await
            .unwrap();
        let requests = requests.await.unwrap();
        assert_eq!(requests[0].0, "/api/cluster/info");
        assert_eq!(requests[1].1, "1.20");
        assert_eq!(requests[1].2["sticky_cache"]["run_id"], "run");
        assert_eq!(requests[1].2["workflow_task_attempt"], 7);
    }

    #[tokio::test]
    async fn cooperative_profile_keeps_protocol_120_on_cached_page_reads() {
        let authoritative = history(1002);
        let (url, requests) = server(vec![(200, page(authoritative[1000..].to_vec(), None))]).await;
        let worker = worker(url, 1_000_000).cooperative_cancellation(true);
        remember(&worker, authoritative[..1001].to_vec());
        let wire = wire(authoritative[..500].to_vec(), 1002, "sticky_hit_expected");
        let mut task = serde_json::from_value(wire.clone()).unwrap();
        worker
            .client
            .load_sticky_history(&mut task, &wire, "worker")
            .await
            .unwrap();
        assert_eq!(requests.await.unwrap()[0].1, "1.20");
    }

    #[tokio::test]
    async fn registration_refusal_deregisters_and_cannot_poll() {
        let response = json!({"registered":true,"worker_id":"worker","namespace":"default","task_queue":"wrong",
            "protocol_version":"1.19","build_id":null,"capabilities":["sticky_execution"],
            "capability_manifest":{"sticky_execution":{"supported":true}},
            "server_capabilities":{"sticky_execution":{"supported":true}}});
        let (url, requests) = server(vec![
            (200, response),
            (
                200,
                json!({"worker_id":"worker","outcome":"removed","recovered_workflow_task_count":0}),
            ),
        ])
        .await;
        let worker = worker(url, 1_000_000);
        assert!(
            matches!(worker.register().await, Err(Error::WorkerLoop(message)) if message.contains("sticky_registration_unconfirmed"))
        );
        assert!(
            matches!(worker.run_once().await, Err(Error::WorkerLoop(message)) if message.contains("sticky_registration_unconfirmed"))
        );
        let requests = requests.await.unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(
            requests[0].2["capability_manifest"]["sticky_execution"]["supported"],
            true
        );
        assert_eq!(requests[1].0, "/api/worker/registrations/worker");
    }

    #[test]
    fn claim_admission_bounds_terminal_cleanup_and_shutdown() {
        let worker = worker("http://127.0.0.1:1".into(), 1_000_000);
        let snapshot = StickySnapshot {
            key: key(),
            history: history(2),
            resume: None,
            delivered: Vec::new(),
        };
        let claim = worker
            .sticky_claim(Some(&snapshot), &[json!({"type":"start_timer"})])
            .unwrap()
            .unwrap();
        assert_eq!(claim["build_id"], SDK_VERSION);
        assert_eq!(claim["worker_id"], "worker");
        assert_eq!(worker.sticky_cache_metrics().unwrap().entries, 1);
        assert!(worker
            .sticky_claim(
                Some(&snapshot),
                &[json!({"type":"acknowledge_cancellation"})]
            )
            .unwrap()
            .is_none());
        assert_eq!(worker.sticky_cache_metrics().unwrap().entries, 0);
        worker
            .sticky_claim(Some(&snapshot), &[json!({"type":"start_timer"})])
            .unwrap();
        drop(ClearCacheOnDrop(worker.client.sticky_cache.clone()));
        assert_eq!(worker.sticky_cache_metrics().unwrap().history_bytes, 0);
        let tiny = self::worker("http://127.0.0.1:1".into(), 1);
        assert!(tiny
            .sticky_claim(Some(&snapshot), &[json!({"type":"start_timer"})])
            .unwrap()
            .is_none());
        assert_eq!(tiny.sticky_cache_metrics().unwrap().entries, 0);
    }

    fn suffix_wire(
        events: Vec<Value>,
        after: u64,
        last: u64,
        mode: &str,
        token: Option<&str>,
    ) -> Value {
        json!({"task_id":"task-now","workflow_id":"workflow","run_id":"run","workflow_type":"Test",
            "workflow_task_attempt":7,"lease_owner":"worker","payload_codec":"avro",
            "history_events":events,"total_history_events":last,"last_history_sequence":last,
            "history_after_sequence":after,"history_last_sequence":last,
            "next_history_page_token":token,"sticky_replay_mode":mode})
    }
    fn suffix_worker(url: String, supported: bool, cached: usize) -> Worker {
        let worker = worker(url, 1_000_000);
        worker
            .client
            .sticky_history_suffix_supported
            .store(supported, Ordering::Release);
        assert!(worker
            .client
            .sticky_cache
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .remember(key(), &history(cached), None, Instant::now()));
        worker
    }
    async fn load(worker: &Worker, wire: &Value) -> StickySnapshot {
        let mut task = serde_json::from_value(wire.clone()).unwrap();
        worker
            .client
            .load_sticky_history(&mut task, wire, "worker")
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn suffix_hit_appends_to_the_cached_prefix_without_a_fetch() {
        let (url, requests) = server(vec![]).await;
        let worker = suffix_worker(url, true, 4);
        let snapshot = load(
            &worker,
            &suffix_wire(history(6)[4..].to_vec(), 4, 6, "sticky_hit_expected", None),
        )
        .await;
        assert_eq!(snapshot.history, history(6));
        assert!(snapshot.resume.is_none());
        assert_eq!(worker.sticky_cache_metrics().unwrap().hit, 1);
        assert!(requests.await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn suffix_that_does_not_continue_the_cache_refetches_from_the_start() {
        let all = history(7);
        let cases: Vec<(&str, Vec<Value>, u64, u64)> = vec![
            ("gap", all[5..7].to_vec(), 4, 7),
            ("overlap", all[3..6].to_vec(), 4, 6),
            ("non-contiguous", vec![all[4].clone(), all[6].clone()], 4, 7),
            ("ends-short", all[4..5].to_vec(), 4, 6),
            ("boundary-differs", all[4..6].to_vec(), 3, 6),
        ];
        for (name, events, after, last) in cases {
            let (url, requests) = server(vec![(200, page(history(last as usize), None))]).await;
            let worker = suffix_worker(url, true, 4);
            let snapshot = load(
                &worker,
                &suffix_wire(events, after, last, "sticky_hit_expected", None),
            )
            .await;
            assert_eq!(snapshot.history, history(last as usize), "{name}");
            let metrics = worker.sticky_cache_metrics().unwrap();
            assert_eq!((metrics.hit, metrics.forced_cold_replay), (0, 1), "{name}");
            let requests = requests.await.unwrap();
            assert_eq!(requests.len(), 1, "{name}");
            assert_eq!(requests[0].2["next_history_page_token"], "MA==", "{name}");
            assert_eq!(requests[0].2["lease_owner"], "worker", "{name}");
        }
    }

    #[tokio::test]
    async fn cold_unsupported_or_non_sticky_suffix_is_never_replayed_as_full_history() {
        for (supported, cached, mode) in [
            (true, 0, "sticky_hit_expected"),
            (false, 4, "sticky_hit_expected"),
            (true, 4, "forced_cold_replay"),
        ] {
            let (url, requests) = server(vec![(200, page(history(6), None))]).await;
            let worker = worker(url, 1_000_000);
            worker
                .client
                .sticky_history_suffix_supported
                .store(supported, Ordering::Release);
            if cached > 0 {
                assert!(worker
                    .client
                    .sticky_cache
                    .as_ref()
                    .unwrap()
                    .lock()
                    .unwrap()
                    .remember(key(), &history(cached), None, Instant::now()));
            }
            let snapshot = load(
                &worker,
                &suffix_wire(history(6)[4..].to_vec(), 4, 6, mode, None),
            )
            .await;
            assert_eq!(snapshot.history, history(6));
            assert_eq!(
                requests.await.unwrap()[0].2["next_history_page_token"],
                "MA=="
            );
        }
    }

    #[tokio::test]
    async fn paged_suffix_is_assembled_before_it_is_checked() {
        let (url, requests) = server(vec![(200, page(history(8)[6..].to_vec(), None))]).await;
        let worker = suffix_worker(url, true, 4);
        let wire = suffix_wire(
            history(8)[4..6].to_vec(),
            4,
            8,
            "sticky_hit_expected",
            Some("suffix:6"),
        );
        assert_eq!(load(&worker, &wire).await.history, history(8));
        assert_eq!(worker.sticky_cache_metrics().unwrap().hit, 1);
        assert_eq!(
            requests.await.unwrap()[0].2["next_history_page_token"],
            "suffix:6"
        );
    }

    #[tokio::test]
    async fn registration_advertises_suffixes_and_reads_server_support() {
        for (server_entry, expected) in [
            (json!({"supported":true,"version":1}), true),
            (json!({"supported":true,"version":2}), false),
            (Value::Null, false),
        ] {
            let response = json!({"registered":true,"worker_id":"worker","namespace":"default","task_queue":"queue",
                "protocol_version":"1.19","build_id":null,"capabilities":["sticky_execution","sticky_history_suffix"],
                "capability_manifest":{"sticky_execution":{"supported":true}},
                "server_capabilities":{"sticky_execution":{"supported":true},"sticky_history_suffix":server_entry}});
            let (url, requests) = server(vec![(200, response)]).await;
            let worker = worker(url, 1_000_000);
            worker.register().await.unwrap();
            assert_eq!(
                worker
                    .client
                    .sticky_history_suffix_supported
                    .load(Ordering::Acquire),
                expected
            );
            let requests = requests.await.unwrap();
            let body = &requests[0].2;
            assert!(body["capabilities"]
                .as_array()
                .unwrap()
                .iter()
                .any(|capability| capability == "sticky_history_suffix"));
            assert_eq!(
                body["capability_manifest"]["sticky_history_suffix"],
                json!({"supported":true,"minimum_protocol_version":"1.18","version":1})
            );
        }
    }

    #[test]
    fn claim_reports_the_cached_last_sequence_only_with_server_support() {
        let worker = worker("http://127.0.0.1:1".into(), 1_000_000);
        let snapshot = StickySnapshot {
            key: key(),
            history: history(5),
            resume: None,
            delivered: Vec::new(),
        };
        let claim = worker
            .sticky_claim(Some(&snapshot), &[json!({"type":"start_timer"})])
            .unwrap()
            .unwrap();
        assert!(claim.get("history_last_sequence").is_none());
        worker
            .client
            .sticky_history_suffix_supported
            .store(true, Ordering::Release);
        let claim = worker
            .sticky_claim(Some(&snapshot), &[json!({"type":"start_timer"})])
            .unwrap()
            .unwrap();
        assert_eq!(claim["history_last_sequence"], 5);
    }
}

#[cfg(test)]
#[path = "tests/sticky_late_signal_sequence.rs"]
mod late_signal_sequence_tests;
