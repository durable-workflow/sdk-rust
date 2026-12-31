//! Managed-worker caching is separate from the public full-history client API.

use super::*;
use history_loader::{HistoryClaim, HistoryView};
use sticky_workflow_cache::{CacheKey, StickyWorkflowCache};

#[derive(Clone, Debug)]
pub(super) struct StickySnapshot {
    key: CacheKey,
    history: Vec<Value>,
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
        self.registered = Arc::new(AtomicBool::new(false));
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
        if !cache.remember(snapshot.key.clone(), &snapshot.history, Instant::now()) {
            return Ok(None);
        }
        let metrics = cache.metrics(Instant::now());
        let mut claim = json!({"worker_id":self.worker_id,"workflow_id":snapshot.key.workflow_id,
            "run_id":snapshot.key.run_id,"build_id":snapshot.key.build_id,"ttl_seconds":cache.ttl_seconds(),
            "metrics":{"hit":metrics.hit,"miss":metrics.miss,"eviction":metrics.eviction,
                "forced_cold_replay":metrics.forced_cold_replay}});
        // sticky_history_suffix v1: the Server sends the next suffix after exactly this sequence.
        if let Some(last) = snapshot
            .history
            .last()
            .and_then(|event| event["sequence"].as_u64())
        {
            claim["history_last_sequence"] = json!(last);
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
    pub(super) fn sticky_key(
        &self,
        workflow_id: Option<&str>,
        run_id: Option<&str>,
    ) -> Result<CacheKey> {
        let named = |id: Option<&str>| id.filter(|id| !id.is_empty()).map(str::to_owned);
        Ok(CacheKey {
            workflow_id: named(workflow_id).ok_or_else(|| invalid("workflow ID is missing"))?,
            run_id: named(run_id).ok_or_else(|| invalid("run ID is missing"))?,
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
        let key = self.sticky_key(task.workflow_id.as_deref(), task.run_id.as_deref())?;
        let cache = self
            .sticky_cache
            .as_ref()
            .ok_or_else(|| invalid("cache profile is disabled"))?;
        let view = HistoryView::read(wire)?;
        let continues = view.continues_a_kept_run();
        let kept = cache
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?
            .lookup(&key, Instant::now());
        let claim = HistoryClaim::workflow_task(task, worker_id);
        let (history, hit) = self.load_history(&claim, view, kept).await?;
        {
            let mut cache = cache.lock().map_err(|_| Error::WorkflowStatePoisoned)?;
            if !hit {
                cache.discard(&key);
            }
            cache.record_replay(hit, continues && !hit);
        }
        task.take_history(history.clone())?;
        Ok(StickySnapshot { key, history })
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
            let tasks = crate::tests::server_fields::Tasks::default();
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
                let sent = captured.last().unwrap();
                let (_, encoded) = tasks.complete(
                    &sent.0,
                    "default",
                    &sent.2.to_string(),
                    &status.to_string(),
                    &body.to_string(),
                );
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
            Err(Error::Codec(message)) if message.contains("doesn't reach its end"))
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
        };
        let entries = encode_typed_envelope(
            &AvroValue::from_serialize(&json!({"status":"waiting"})).unwrap(),
            DEFAULT_CODEC,
        )
        .unwrap();
        let commands = vec![json!({"type":"upsert_memo","entries":entries})];
        let claim = worker.sticky_claim(Some(&snapshot), &commands).unwrap();
        let client = &worker.client;
        let mut completion = client
            .workflow_completion(
                "task-now",
                "worker",
                7,
                commands,
                Vec::new(),
                Vec::new(),
                claim,
            )
            .unwrap();
        client
            .place_workflow_payloads(&mut completion, false)
            .await
            .unwrap();
        client.send_workflow_completion(completion).await.unwrap();
        let requests = requests.await.unwrap();
        assert_eq!(requests[0].0, "/api/cluster/info");
        assert_eq!(requests[1].1, "1.20");
        assert_eq!(requests[1].2["sticky_cache"]["run_id"], "run");
        assert_eq!(requests[1].2["workflow_task_attempt"], 7);
    }

    #[tokio::test]
    async fn cooperative_profile_keeps_protocol_120_on_cached_page_reads() {
        let authoritative = history(502);
        let (url, requests) = server(vec![(200, page(authoritative[500..].to_vec(), None))]).await;
        let worker = worker(url, 1_000_000);
        let wire = wire(authoritative[..500].to_vec(), 502, "sticky_hit_expected");
        let mut task = serde_json::from_value(wire.clone()).unwrap();
        worker
            .client
            .load_sticky_history(&mut task, &wire, "worker")
            .await
            .unwrap();
        assert_eq!(requests.await.unwrap()[0].1, "1.20");
    }

    #[test]
    fn claim_admission_bounds_terminal_cleanup_and_shutdown() {
        let worker = worker("http://127.0.0.1:1".into(), 1_000_000);
        let snapshot = StickySnapshot {
            key: key(),
            history: history(2),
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
    fn suffix_worker(url: String, cached: usize) -> Worker {
        let worker = worker(url, 1_000_000);
        assert!(worker
            .client
            .sticky_cache
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .remember(key(), &history(cached), Instant::now()));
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
        let worker = suffix_worker(url, 4);
        let snapshot = load(
            &worker,
            &suffix_wire(history(6)[4..].to_vec(), 4, 6, "sticky_hit_expected", None),
        )
        .await;
        assert_eq!(snapshot.history, history(6));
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
            let worker = suffix_worker(url, 4);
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
    async fn cold_or_non_sticky_suffix_is_never_replayed_as_full_history() {
        for (cached, mode) in [(0, "sticky_hit_expected"), (4, "forced_cold_replay")] {
            let (url, requests) = server(vec![(200, page(history(6), None))]).await;
            let worker = worker(url, 1_000_000);
            if cached > 0 {
                assert!(worker
                    .client
                    .sticky_cache
                    .as_ref()
                    .unwrap()
                    .lock()
                    .unwrap()
                    .remember(key(), &history(cached), Instant::now()));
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
        let worker = suffix_worker(url, 4);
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

    #[test]
    fn claim_reports_the_cached_last_sequence() {
        let worker = worker("http://127.0.0.1:1".into(), 1_000_000);
        let snapshot = StickySnapshot {
            key: key(),
            history: history(5),
        };
        let claim = worker
            .sticky_claim(Some(&snapshot), &[json!({"type":"start_timer"})])
            .unwrap()
            .unwrap();
        assert_eq!(claim["history_last_sequence"], 5);
    }
}
