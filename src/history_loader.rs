//! Reads the whole history that a workflow task, a query or an update validation replays.
//!
//! The first page comes with the task, and the others by token. A worker that still has the run
//! reads only the events after the ones that it has. No code ever runs on a part of a history.

use super::*;
use std::collections::BTreeSet;
use sticky_workflow_cache::contiguous;

/// The token of the page that starts at the first event.
pub(super) const HISTORY_START: &str = "MA==";

fn invalid(message: &str) -> Error {
    Error::Codec(format!("workflow_history_invalid: {message}"))
}

pub(super) fn incomplete() -> Error {
    invalid("it has a gap or doesn't reach its end")
}

/// Whose history is read, and the claim that allows it.
pub(super) struct HistoryClaim {
    route: &'static str,
    id_field: &'static str,
    attempt_field: &'static str,
    id: String,
    owner: String,
    attempt: u64,
}

impl HistoryClaim {
    pub(super) fn workflow_task(task: &WorkflowTask, owner: &str) -> Self {
        Self {
            route: "workflow-tasks",
            id_field: "task_id",
            attempt_field: "workflow_task_attempt",
            id: task.task_id.clone(),
            owner: owner.to_owned(),
            attempt: task.workflow_task_attempt,
        }
    }

    fn observation(task: &Value) -> Result<Self> {
        let (route, id_field, attempt_field) = if task.get("query_task_id").is_some() {
            ("query-tasks", "query_task_id", "query_task_attempt")
        } else {
            (
                "update-validation-tasks",
                "update_validation_task_id",
                "update_validation_attempt",
            )
        };
        let text = |field: &str| task[field].as_str().map(str::to_owned);
        match (
            text(id_field),
            text("lease_owner"),
            task[attempt_field].as_u64(),
        ) {
            (Some(id), Some(owner), Some(attempt)) => Ok(Self {
                route,
                id_field,
                attempt_field,
                id,
                owner,
                attempt,
            }),
            _ => Err(invalid("the task lacks its ID, owner or attempt")),
        }
    }
}

/// What a task says about its history.
pub(super) struct HistoryView {
    events: Vec<Value>,
    token: Option<String>,
    after: u64,
    last: Option<u64>,
    mode: Option<String>,
}

impl HistoryView {
    pub(super) fn read(task: &Value) -> Result<Self> {
        let events = match task.get("history_events") {
            None | Some(Value::Null) => Vec::new(),
            Some(Value::Array(events)) => events.clone(),
            Some(_) => return Err(invalid("history_events is not a list")),
        };
        Ok(Self {
            events,
            token: task["next_history_page_token"].as_str().map(str::to_owned),
            after: task["history_after_sequence"].as_u64().unwrap_or(0),
            last: [
                "history_last_sequence",
                "last_history_sequence",
                "total_history_events",
            ]
            .iter()
            .find_map(|field| task[*field].as_u64()),
            mode: task["sticky_replay_mode"].as_str().map(str::to_owned),
        })
    }

    pub(super) fn continues_a_kept_run(&self) -> bool {
        self.after > 0
            || matches!(
                self.mode.as_deref(),
                Some("sticky_hit_expected" | "forced_cold_replay")
            )
    }
}

impl Client {
    /// Read every event, and whether the kept ones were used.
    pub(super) async fn load_history(
        &self,
        claim: &HistoryClaim,
        view: HistoryView,
        kept: Option<Vec<Value>>,
    ) -> Result<(Vec<Value>, bool)> {
        let starts = view
            .events
            .first()
            .is_some_and(|event| event["sequence"] == 1);
        let reload = view.after > 0 || view.continues_a_kept_run() && !starts;
        if view.after > 0 && view.mode.as_deref() == Some("sticky_hit_expected") {
            if let Some(mut history) = kept.filter(|kept| kept.len() as u64 == view.after) {
                history.extend(view.events.iter().cloned());
                let history = self
                    .read_history_pages(claim, history, view.token.clone(), view.last, None)
                    .await?;
                if contiguous(&history) && view.last == Some(history.len() as u64) {
                    return Ok((history, true));
                }
            }
        }
        let (events, token) = if reload {
            (Vec::new(), Some(HISTORY_START.to_owned()))
        } else {
            (view.events, view.token)
        };
        let paged = token.is_some();
        let history = self
            .read_history_pages(claim, events, token, view.last, None)
            .await?;
        if (paged || view.last.is_some())
            && (!contiguous(&history) || view.last.is_some_and(|last| last != history.len() as u64))
        {
            return Err(incomplete());
        }
        Ok((history, false))
    }

    /// Replace the first page of a query or an update validation with the whole history.
    pub(super) async fn load_observed_history(&self, task: &mut Value) -> Result<()> {
        if task["workflow_task_turns"]
            .as_array()
            .is_some_and(|turns| !turns.is_empty())
        {
            return Err(crate::has_turns(None));
        }
        let view = HistoryView::read(task)?;
        let kept = match (&self.sticky_cache, view.after) {
            (Some(cache), 1..) => {
                let key = self.sticky_key(task["workflow_id"].as_str(), task["run_id"].as_str())?;
                cache
                    .lock()
                    .map_err(|_| Error::WorkflowStatePoisoned)?
                    .lookup(&key, Instant::now())
            }
            _ => None,
        };
        if view.token.is_some() || view.after > 0 || view.last.is_some() {
            let claim = HistoryClaim::observation(task)?;
            let (history, _) = self.load_history(&claim, view, kept).await?;
            task["history_events"] = Value::Array(history);
        }
        Ok(())
    }

    /// Add the pages from `token` on to `events`, until there is no token.
    ///
    /// It stops at `last`, the claim's last event: the run may have gone on since. Without one it
    /// reads a fresh view, for example after a checkpoint, and the first page says where that ends.
    /// `verified` keeps the external payloads that were read, for a caller that reads twice.
    pub(super) async fn read_history_pages(
        &self,
        claim: &HistoryClaim,
        mut events: Vec<Value>,
        mut token: Option<String>,
        mut last: Option<u64>,
        mut verified: Option<&mut runtime_payloads::VerifiedPayloads>,
    ) -> Result<Vec<Value>> {
        let path = format!(
            "/worker/{}/{}/history",
            claim.route,
            percent_encode_path_segment(&claim.id)
        );
        let mut seen = BTreeSet::new();
        let ends = |last: Option<u64>| last.map_or(usize::MAX, |last| last as usize);
        let fresh = last.is_none();
        while let Some(current) = token.take().filter(|_| events.len() < ends(last)) {
            if current.trim().is_empty() || !seen.insert(current.clone()) {
                return Err(invalid("a page's token is empty or repeated"));
            }
            let mut body = json!({
                "lease_owner": claim.owner, "next_history_page_token": current,
                "history_page_size": WORKFLOW_HISTORY_PAGE_SIZE,
            });
            body[claim.attempt_field] = json!(claim.attempt);
            let mut page = match verified.as_deref_mut() {
                Some(verified) => {
                    let protocol = RequestProtocol::Worker("1.20");
                    let mut page: Value = self
                        .request_json_unresolved_with_timeout(
                            reqwest::Method::POST,
                            &path,
                            protocol,
                            Some(&body),
                            Duration::from_secs(60),
                        )
                        .await?;
                    self.resolve_runtime_payloads_with_cache(&mut page, &path, protocol, verified)
                        .await?;
                    page
                }
                None => {
                    self.workflow_task_or_direct_post(&path, "1.20", &body, false)
                        .await?
                }
            };
            if page[claim.id_field] != claim.id.as_str()
                || page[claim.attempt_field].as_u64() != Some(claim.attempt)
            {
                return Err(invalid("a page belongs to another task or attempt"));
            }
            let Value::Array(rows) = page["history_events"].take() else {
                return Err(invalid("a page has no events"));
            };
            if rows.len() > WORKFLOW_HISTORY_PAGE_SIZE || rows.iter().any(|row| !row.is_object()) {
                return Err(invalid("a page is too large or has a malformed event"));
            }
            token = match page.get_mut("next_history_page_token").map(Value::take) {
                Some(Value::Null) => None,
                Some(Value::String(next)) if !rows.is_empty() => Some(next),
                _ => return Err(invalid("a page has an invalid token or doesn't go on")),
            };
            events.extend(rows);
            last = last.or_else(|| page["total_history_events"].as_u64());
        }
        if fresh && last.is_some_and(|last| last > events.len() as u64) {
            return Err(incomplete());
        }
        events.truncate(ends(last));
        Ok(events)
    }
}
