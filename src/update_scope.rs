//! sdk-rust#551: an update handler requests a cancellation scope's
//! cancellation. The request rides in the completion that carries the
//! update's `complete_update`, ahead of it, so the Server records it at the
//! next authored sequence. Replay tells it from workflow code's requests by
//! the workflow task it shares with the update's outcome.

use crate::{
    cancellation_scope::{self, CancellationScopeHistory},
    cancellation_scope_capability, json, Error, HistoryEvent, QueryContext, Result, Value,
};
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
    time::Duration,
};

/// What an update handler's context may request. A query's context has none.
#[derive(Clone, Debug, Default)]
pub(crate) struct UpdateScopeRequests {
    advertised: bool,
    commands: Arc<Mutex<Vec<Value>>>,
}

impl UpdateScopeRequests {
    pub(crate) fn new(advertised: bool) -> Self {
        Self {
            advertised,
            commands: Arc::default(),
        }
    }

    /// The handler's `request_scope_cancellation` commands, in call order.
    pub(crate) fn take(&self) -> Vec<Value> {
        self.commands
            .lock()
            .map(|mut commands| std::mem::take(&mut *commands))
            .unwrap_or_default()
    }
}

/// Events that close an operation a scope may hold.
const CLOSED: [&str; 16] = [
    "ActivityCompleted",
    "ActivityFailed",
    "ActivityTimedOut",
    "ActivityCancelled",
    "TimerFired",
    "TimerCancelled",
    "ChildRunCompleted",
    "ChildRunFailed",
    "ChildRunCancelled",
    "ChildRunTerminated",
    "ConditionWaitSatisfied",
    "ConditionWaitTimedOut",
    "ConditionWaitCancelled",
    "SignalWaitReceived",
    "SignalWaitTimedOut",
    "SignalWaitCancelled",
];

impl QueryContext {
    /// The cancellation scope of the operation the run is waiting on: its
    /// latest activity, timer, child workflow or wait that has not closed.
    /// `None` when that operation runs outside every scope, nothing is
    /// open, or the history holds no scopes.
    pub fn cancellation_scope_id(&self) -> Option<String> {
        let scopes =
            CancellationScopeHistory::read(self.history_events(), self.run_id.as_deref()?).ok()?;
        let closed: BTreeSet<u64> = self
            .history_events()
            .iter()
            .filter(|event| CLOSED.contains(&event.event_type.as_str()))
            .filter_map(|event| event.payload["sequence"].as_u64())
            .collect();
        scopes
            .memberships
            .iter()
            .rev()
            .find(|(sequence, _)| !closed.contains(sequence))
            .map(|(_, scope)| scope.clone())
            .filter(|scope| scope != "root")
    }

    /// From an update handler, request the cancellation of `scope_id`, a
    /// scope this run opened, with the Server's default cleanup budget (30
    /// seconds).
    ///
    /// The worker sends the request with the update's `complete_update`, in
    /// the same workflow task completion; a handler that returns an error
    /// sends none. The Server delivers the cancellation on a later workflow
    /// task, as for [`crate::CancellationScope::cancel`]: the scope's awaited
    /// call returns [`Error::CancellationScopeRequested`].
    ///
    /// A query handler gets [`Error::InvalidCooperativeCancellation`]:
    /// queries stay read-only. Without a Server that advertises
    /// `cancellation_scopes` version 1 to this cooperative worker, the call
    /// returns [`Error::CancellationScopeExecutionUnavailable`].
    pub fn request_scope_cancellation(&self, scope_id: &str, reason: Option<&str>) -> Result<()> {
        self.request_scope(scope_id, reason, None)
    }

    /// [`QueryContext::request_scope_cancellation`] with a cleanup budget of
    /// 1 to 3600 seconds.
    pub fn request_scope_cancellation_with_cleanup_timeout(
        &self,
        scope_id: &str,
        reason: Option<&str>,
        cleanup_timeout: Duration,
    ) -> Result<()> {
        self.request_scope(scope_id, reason, Some(cleanup_timeout))
    }

    fn request_scope(
        &self,
        scope_id: &str,
        reason: Option<&str>,
        cleanup_timeout: Option<Duration>,
    ) -> Result<()> {
        let Some(requests) = self.update_scopes.as_ref() else {
            return Err(Error::InvalidCooperativeCancellation(
                "invalid_scope_cancellation_request: query handlers are read-only; only an update handler can request a scope's cancellation".into(),
            ));
        };
        if !requests.advertised {
            return Err(Error::CancellationScopeExecutionUnavailable);
        }
        let cleanup_timeout_seconds =
            cancellation_scope::request_arguments(reason, cleanup_timeout)?;
        let opened = self.run_id.as_deref().is_some_and(|run_id| {
            CancellationScopeHistory::read(self.history_events(), run_id).is_ok_and(|scopes| {
                scopes
                    .openings
                    .values()
                    .any(|opening| opening.scope_id == scope_id)
            })
        });
        if !opened {
            return Err(Error::InvalidCooperativeCancellation(format!(
                "invalid_scope_cancellation_request: scope {scope_id} is not one this run opened"
            )));
        }
        let mut command =
            json!({"type": cancellation_scope_capability::REQUEST_COMMAND, "scope_id": scope_id});
        if let Some(reason) = reason {
            command["reason"] = json!(reason);
        }
        if let Some(seconds) = cleanup_timeout_seconds {
            command["cleanup_timeout_seconds"] = json!(seconds);
        }
        requests
            .commands
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?
            .push(command);
        Ok(())
    }
}

/// Sequences of `ScopeCancellationRequested` steps an update handler made:
/// each shares its workflow task with an `UpdateApplied` or
/// `UpdateCompleted` event. Workflow code never authors them, so replay
/// leaves them out of its recorded commands.
pub(crate) fn update_request_sequences(events: &[HistoryEvent]) -> BTreeSet<u64> {
    let task = |event: &HistoryEvent| {
        event
            .raw
            .get("workflow_task_id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
    };
    let update_tasks: BTreeSet<String> = events
        .iter()
        .filter(|event| {
            matches!(
                event.event_type.as_str(),
                "UpdateApplied" | "UpdateCompleted"
            )
        })
        .filter_map(task)
        .collect();
    events
        .iter()
        .filter(|event| event.event_type == "ScopeCancellationRequested")
        .filter(|event| task(event).is_some_and(|id| update_tasks.contains(&id)))
        .filter_map(|event| event.payload["sequence"].as_u64())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AvroValue, Value};

    const RUN: &str = "run-551";

    fn event(sequence: u64, kind: &str, payload: Value, task: Option<&str>) -> HistoryEvent {
        serde_json::from_value(json!({"id": format!("event-{sequence}"), "sequence": sequence,
            "event_type": kind, "namespace": "default", "payload": payload, "workflow_task_id": task}))
        .unwrap()
    }

    fn scoped() -> Vec<HistoryEvent> {
        vec![
            event(1, "WorkflowStarted", json!({}), None),
            event(
                2,
                "CancellationScopeOpened",
                json!({"schema": "durable-workflow.cancellation-scope/v1",
                "workflow_run_id": RUN, "sequence": 1, "scope_id": "scope-a",
                "parent_scope_id": "root", "shield_parent": false}),
                None,
            ),
            event(
                3,
                "TimerScheduled",
                json!({"sequence": 2, "delay_seconds": 3600,
                "cancellation_scope_id": "scope-a"}),
                None,
            ),
        ]
    }

    fn context(history: Vec<HistoryEvent>, scopes: Option<UpdateScopeRequests>) -> QueryContext {
        QueryContext {
            workflow_id: Some("workflow-551".into()),
            run_id: Some(RUN.into()),
            workflow_type: "scoped".into(),
            run_status: Some("running".into()),
            workflow_input: json!([]),
            workflow_input_avro_value: AvroValue::Null,
            history_events: Arc::new(history),
            signal_events: Arc::default(),
            replay_time: None,
            update_scopes: scopes,
        }
    }

    #[test]
    fn query_handlers_stay_read_only() {
        let error = context(scoped(), None)
            .request_scope_cancellation("scope-a", None)
            .unwrap_err();
        assert!(
            error.to_string().contains("query handlers are read-only"),
            "{error}"
        );
    }

    #[test]
    fn an_update_needs_a_server_that_advertises_scopes() {
        let requests = UpdateScopeRequests::new(false);
        let error = context(scoped(), Some(requests.clone()))
            .request_scope_cancellation("scope-a", None)
            .unwrap_err();
        assert!(
            matches!(error, Error::CancellationScopeExecutionUnavailable),
            "{error}"
        );
        assert!(requests.take().is_empty());
    }

    #[test]
    fn an_update_cancels_only_a_scope_this_run_opened() {
        let requests = UpdateScopeRequests::new(true);
        let ctx = context(scoped(), Some(requests.clone()));
        let error = ctx
            .request_scope_cancellation("scope-elsewhere", None)
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("scope-elsewhere is not one this run opened"),
            "{error}"
        );
        let error = ctx
            .request_scope_cancellation_with_cleanup_timeout(
                "scope-a",
                None,
                Duration::from_secs(3601),
            )
            .unwrap_err();
        assert!(error.to_string().contains("1 to 3600 seconds"), "{error}");
        assert!(requests.take().is_empty());

        ctx.request_scope_cancellation_with_cleanup_timeout(
            "scope-a",
            Some("stop"),
            Duration::from_secs(30),
        )
        .unwrap();
        assert_eq!(
            requests.take(),
            vec![
                json!({"type": "request_scope_cancellation", "scope_id": "scope-a",
                "reason": "stop", "cleanup_timeout_seconds": 30})
            ]
        );
    }

    #[test]
    fn the_waited_on_scope_is_the_latest_open_operations() {
        assert_eq!(
            context(scoped(), None).cancellation_scope_id().as_deref(),
            Some("scope-a")
        );
        let mut closed = scoped();
        closed.push(event(
            4,
            "TimerFired",
            json!({"sequence": 2, "cancellation_scope_id": "scope-a"}),
            None,
        ));
        assert_eq!(context(closed.clone(), None).cancellation_scope_id(), None);
        closed.push(event(
            5,
            "TimerScheduled",
            json!({"sequence": 3, "delay_seconds": 60}),
            None,
        ));
        assert_eq!(
            context(closed, None).cancellation_scope_id(),
            None,
            "a root wait is in no scope"
        );
    }

    #[test]
    fn replay_leaves_out_only_the_requests_an_update_made() {
        let mut history = scoped();
        history.extend([
            event(
                4,
                "ScopeCancellationRequested",
                json!({"sequence": 3, "scope_id": "scope-a"}),
                Some("task-body"),
            ),
            event(
                5,
                "ScopeCancellationRequested",
                json!({"sequence": 4, "scope_id": "scope-a"}),
                Some("task-update"),
            ),
            event(
                6,
                "UpdateApplied",
                json!({"sequence": 5, "update_id": "update-1"}),
                Some("task-update"),
            ),
            event(
                7,
                "UpdateCompleted",
                json!({"sequence": 5, "update_id": "update-1"}),
                Some("task-update"),
            ),
        ]);
        assert_eq!(update_request_sequences(&history), BTreeSet::from([4]));
        for event in &mut history {
            event.raw.remove("workflow_task_id");
        }
        assert!(update_request_sequences(&history).is_empty());
    }
}
