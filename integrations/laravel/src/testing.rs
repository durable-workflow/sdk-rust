//! A fake for tests, modeled on the PHP bridge's `LaravelWorkflowClientFake`.
//!
//! [`DurableWorkflow::fake`] swaps a fake into the application, so code that takes
//! `Inject<DurableWorkflow>` records what it does instead of contacting a Server:
//!
//! ```no_run
//! use durable_workflow_laravel::DurableWorkflow;
//! use laravel::testing::MakesHttpRequests;
//! use serde_json::json;
//!
//! # async fn test(app: laravel::Application) {
//! let workflows = DurableWorkflow::fake(&app);
//! workflows.set_query_result("order-42", "status", "approved");
//!
//! app.post("/orders").json(json!({ "id": 42 })).await.assert_ok();
//!
//! workflows.assert_workflow_started_with("orders.checkout", json!({ "id": 42 }));
//! # }
//! ```

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use durable_workflow::{Uuid, Value, WorkflowStartOptions};
use laravel::Application;
use serde::Serialize;

use crate::client::to_json;
use crate::{DurableWorkflow, DurableWorkflowConfig, Error, Result};

/// A workflow start that the fake recorded.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct StartedWorkflow {
    /// The workflow type.
    pub workflow_type: String,
    /// The workflow ID, given or generated.
    pub workflow_id: String,
    /// The run ID that the fake generated.
    pub run_id: Option<String>,
    /// The task queue, given or configured.
    pub task_queue: String,
    /// The input, as JSON.
    pub input: Value,
    /// The requested execution timeout, in seconds, or zero when omitted.
    pub execution_timeout_seconds: u64,
    /// The requested run timeout, in seconds, or zero when omitted.
    pub run_timeout_seconds: u64,
}

/// A call to `DurableWorkflow::start_once` that the fake recorded.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct StartOnceCall {
    /// The requested workflow type.
    pub workflow_type: String,
    /// The requested workflow ID.
    pub workflow_id: String,
    /// The returned run ID.
    pub run_id: String,
    /// The requested input as JSON.
    pub input: Value,
    /// Whether the call created a run.
    pub newly_started: bool,
}

#[derive(Clone)]
pub(crate) struct OpenRun {
    pub(crate) workflow_type: String,
    pub(crate) run_id: String,
}

/// What an [`Interaction`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum InteractionKind {
    /// A signal.
    Signal,
    /// A query.
    Query,
    /// An update.
    Update,
    /// A wait for the workflow's result.
    Result,
    /// A cancellation request.
    Cancel,
}

impl InteractionKind {
    fn label(self) -> &'static str {
        match self {
            Self::Signal => "signal",
            Self::Query => "query",
            Self::Update => "update",
            Self::Result => "result",
            Self::Cancel => "cancel",
        }
    }
}

/// A call to an existing workflow that the fake recorded.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct Interaction {
    /// What the call did.
    pub kind: InteractionKind,
    /// The workflow ID.
    pub workflow_id: String,
    /// The signal, query or update name, or the cancellation reason.
    pub name: Option<String>,
    /// The input, as JSON. `null` for results and cancellations.
    pub input: Value,
}

#[derive(Default)]
struct State {
    started: Vec<StartedWorkflow>,
    open_runs: HashMap<String, OpenRun>,
    start_once_calls: Vec<StartOnceCall>,
    interactions: Vec<Interaction>,
    results: HashMap<String, Value>,
    queries: HashMap<(String, String), Value>,
    updates: HashMap<(String, String), Value>,
}

/// Records starts, signals, queries, updates, result waits and cancellations, and answers
/// queries, updates and results with canned values.
///
/// The assertions panic with what the fake recorded, as Laravel's assertions do. Each returns the
/// fake, so assertions chain.
#[derive(Default)]
pub struct DurableWorkflowFake {
    state: Mutex<State>,
}

impl DurableWorkflow {
    /// Replace the application's [`DurableWorkflow`] with a fake, and return the fake.
    ///
    /// Swap the fake in before the requests or commands that use the service. The fake starts
    /// workflows on the configured task queue, as the real service does.
    pub fn fake(app: &Application) -> Arc<DurableWorkflowFake> {
        let task_queue = app.config().get::<DurableWorkflowConfig>().map_or_else(
            || crate::config::DEFAULT_TASK_QUEUE.to_owned(),
            |config| config.task_queue.clone(),
        );
        let fake = Arc::new(DurableWorkflowFake::new());
        app.swap(DurableWorkflow::with_fake(Arc::clone(&fake), task_queue));
        fake
    }
}

impl DurableWorkflowFake {
    /// An empty fake.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Answer every wait for the result of `workflow_id` with `result`.
    pub fn set_workflow_result(&self, workflow_id: &str, result: impl Serialize) -> &Self {
        let result = to_json(&result).expect("the canned workflow result serializes to JSON");
        self.state().results.insert(workflow_id.to_owned(), result);
        self
    }

    /// Answer the query `name` of `workflow_id` with `result`.
    pub fn set_query_result(&self, workflow_id: &str, name: &str, result: impl Serialize) -> &Self {
        let result = to_json(&result).expect("the canned query result serializes to JSON");
        self.state()
            .queries
            .insert((workflow_id.to_owned(), name.to_owned()), result);
        self
    }

    /// Answer the update `name` of `workflow_id` with `result`.
    pub fn set_update_result(
        &self,
        workflow_id: &str,
        name: &str,
        result: impl Serialize,
    ) -> &Self {
        let result = to_json(&result).expect("the canned update result serializes to JSON");
        self.state()
            .updates
            .insert((workflow_id.to_owned(), name.to_owned()), result);
        self
    }

    /// The starts the fake recorded, in order.
    #[must_use]
    pub fn started(&self) -> Vec<StartedWorkflow> {
        self.state().started.clone()
    }

    /// Configure an active run to return when a start-once call uses this ID.
    pub fn set_open_run(&self, workflow_id: &str, workflow_type: &str, run_id: &str) -> &Self {
        self.state().open_runs.insert(
            workflow_id.to_owned(),
            OpenRun {
                workflow_type: workflow_type.to_owned(),
                run_id: run_id.to_owned(),
            },
        );
        self
    }

    /// The start-once calls the fake recorded, including reused runs.
    #[must_use]
    pub fn start_once_calls(&self) -> Vec<StartOnceCall> {
        self.state().start_once_calls.clone()
    }

    /// Assert that a start-once call for this ID had the expected outcome.
    #[track_caller]
    pub fn assert_start_once(&self, workflow_id: &str, newly_started: bool) -> &Self {
        let state = self.state();
        assert!(
            state.start_once_calls.iter().any(|call| {
                call.workflow_id == workflow_id && call.newly_started == newly_started
            }),
            "no start-once call for {workflow_id:?} had newly_started={newly_started}; recorded calls: {:#?}",
            state.start_once_calls,
        );
        self
    }

    /// The signals, queries, updates, result waits and cancellations the fake recorded, in order.
    #[must_use]
    pub fn interactions(&self) -> Vec<Interaction> {
        self.state().interactions.clone()
    }

    /// Assert that a workflow of `workflow_type` started.
    #[track_caller]
    pub fn assert_workflow_started(&self, workflow_type: &str) -> &Self {
        self.assert_workflow_started_where(workflow_type, |_| true)
    }

    /// Assert that a workflow of `workflow_type` started with `input`.
    #[track_caller]
    pub fn assert_workflow_started_with(
        &self,
        workflow_type: &str,
        input: impl Serialize,
    ) -> &Self {
        let input = to_json(&input).expect("the expected input serializes to JSON");
        self.assert_workflow_started_where(workflow_type, |started| started.input == input)
    }

    /// Assert that a workflow of `workflow_type` started and matched `predicate`, which can
    /// check its ID, task queue, input and timeouts.
    #[track_caller]
    pub fn assert_workflow_started_where(
        &self,
        workflow_type: &str,
        predicate: impl Fn(&StartedWorkflow) -> bool,
    ) -> &Self {
        let state = self.state();
        let matched = state
            .started
            .iter()
            .any(|started| started.workflow_type == workflow_type && predicate(started));
        assert!(
            matched,
            "no {workflow_type} workflow start matched the expectation; recorded starts: {:#?}",
            state.started
        );
        drop(state);
        self
    }

    /// Assert that `expected` workflows of `workflow_type` started.
    #[track_caller]
    pub fn assert_workflow_started_times(&self, workflow_type: &str, expected: usize) -> &Self {
        let actual = self
            .state()
            .started
            .iter()
            .filter(|started| started.workflow_type == workflow_type)
            .count();
        assert_eq!(
            actual, expected,
            "expected {expected} {workflow_type} workflow starts, recorded {actual}"
        );
        self
    }

    /// Assert that no workflow of `workflow_type` started.
    #[track_caller]
    pub fn assert_workflow_not_started(&self, workflow_type: &str) -> &Self {
        self.assert_workflow_started_times(workflow_type, 0)
    }

    /// Assert that no workflow started.
    #[track_caller]
    pub fn assert_nothing_started(&self) -> &Self {
        let state = self.state();
        assert!(
            state.started.is_empty(),
            "expected no workflow starts; recorded starts: {:#?}",
            state.started
        );
        drop(state);
        self
    }

    /// Assert that the signal `name` was sent to `workflow_id`.
    #[track_caller]
    pub fn assert_signal_sent(&self, workflow_id: &str, name: &str) -> &Self {
        self.assert_interaction(InteractionKind::Signal, workflow_id, Some(name), None)
    }

    /// Assert that the signal `name` was sent to `workflow_id` with `input`.
    #[track_caller]
    pub fn assert_signal_sent_with(
        &self,
        workflow_id: &str,
        name: &str,
        input: impl Serialize,
    ) -> &Self {
        let input = to_json(&input).expect("the expected input serializes to JSON");
        self.assert_interaction(
            InteractionKind::Signal,
            workflow_id,
            Some(name),
            Some(&input),
        )
    }

    /// Assert that no signal `name` was sent to `workflow_id`.
    #[track_caller]
    pub fn assert_signal_not_sent(&self, workflow_id: &str, name: &str) -> &Self {
        let state = self.state();
        let sent = state.interactions.iter().any(|interaction| {
            matches(
                interaction,
                InteractionKind::Signal,
                workflow_id,
                Some(name),
                None,
            )
        });
        assert!(!sent, "the signal {name} was sent to {workflow_id}");
        drop(state);
        self
    }

    /// Assert that the query `name` ran against `workflow_id`.
    #[track_caller]
    pub fn assert_query_requested(&self, workflow_id: &str, name: &str) -> &Self {
        self.assert_interaction(InteractionKind::Query, workflow_id, Some(name), None)
    }

    /// Assert that the query `name` ran against `workflow_id` with `input`.
    #[track_caller]
    pub fn assert_query_requested_with(
        &self,
        workflow_id: &str,
        name: &str,
        input: impl Serialize,
    ) -> &Self {
        let input = to_json(&input).expect("the expected input serializes to JSON");
        self.assert_interaction(
            InteractionKind::Query,
            workflow_id,
            Some(name),
            Some(&input),
        )
    }

    /// Assert that the update `name` was sent to `workflow_id`.
    #[track_caller]
    pub fn assert_update_requested(&self, workflow_id: &str, name: &str) -> &Self {
        self.assert_interaction(InteractionKind::Update, workflow_id, Some(name), None)
    }

    /// Assert that the update `name` was sent to `workflow_id` with `input`.
    #[track_caller]
    pub fn assert_update_requested_with(
        &self,
        workflow_id: &str,
        name: &str,
        input: impl Serialize,
    ) -> &Self {
        let input = to_json(&input).expect("the expected input serializes to JSON");
        self.assert_interaction(
            InteractionKind::Update,
            workflow_id,
            Some(name),
            Some(&input),
        )
    }

    /// Assert that the application waited for the result of `workflow_id`.
    #[track_caller]
    pub fn assert_result_requested(&self, workflow_id: &str) -> &Self {
        self.assert_interaction(InteractionKind::Result, workflow_id, None, None)
    }

    /// Assert that cancellation of `workflow_id` was requested.
    #[track_caller]
    pub fn assert_cancel_requested(&self, workflow_id: &str) -> &Self {
        self.assert_interaction(InteractionKind::Cancel, workflow_id, None, None)
    }

    #[track_caller]
    fn assert_interaction(
        &self,
        kind: InteractionKind,
        workflow_id: &str,
        name: Option<&str>,
        input: Option<&Value>,
    ) -> &Self {
        let state = self.state();
        let matched = state
            .interactions
            .iter()
            .any(|interaction| matches(interaction, kind, workflow_id, name, input));
        assert!(
            matched,
            "no {} matched {workflow_id}{}; recorded interactions: {:#?}",
            kind.label(),
            name.map(|name| format!(".{name}")).unwrap_or_default(),
            state.interactions
        );
        drop(state);
        self
    }

    pub(crate) fn record_start<T: Serialize>(
        &self,
        workflow_type: &str,
        workflow_id: &str,
        task_queue: &str,
        timeouts: &WorkflowStartOptions,
        input: &T,
    ) -> Result<StartedWorkflow> {
        let started = new_start(
            workflow_type,
            workflow_id,
            task_queue,
            timeouts,
            to_json(input)?,
        );
        self.state().started.push(started.clone());
        Ok(started)
    }

    pub(crate) fn record_start_once<T: Serialize>(
        &self,
        workflow_type: &str,
        workflow_id: &str,
        task_queue: &str,
        input: &T,
    ) -> Result<(OpenRun, bool)> {
        let input = to_json(input)?;
        let mut state = self.state();
        let active = state.open_runs.get(workflow_id).cloned().or_else(|| {
            state
                .started
                .iter()
                .rev()
                .find(|started| started.workflow_id == workflow_id)
                .and_then(|started| {
                    Some(OpenRun {
                        workflow_type: started.workflow_type.clone(),
                        run_id: started.run_id.clone()?,
                    })
                })
        });
        if let Some(run) = &active {
            Error::check_start_once_type(workflow_id, &run.workflow_type, workflow_type)?;
        }
        let newly_started = active.is_none();
        let run = active.unwrap_or_else(|| {
            let started = new_start(
                workflow_type,
                workflow_id,
                task_queue,
                &WorkflowStartOptions::default(),
                input.clone(),
            );
            let run = OpenRun {
                workflow_type: started.workflow_type.clone(),
                run_id: started.run_id.clone().expect("the fake creates a run ID"),
            };
            state.started.push(started);
            run
        });
        state.start_once_calls.push(StartOnceCall {
            workflow_type: workflow_type.to_owned(),
            workflow_id: workflow_id.to_owned(),
            run_id: run.run_id.clone(),
            input,
            newly_started,
        });
        Ok((run, newly_started))
    }

    pub(crate) fn record_signal<T: Serialize>(
        &self,
        workflow_id: &str,
        name: &str,
        input: &T,
    ) -> Result<()> {
        self.record(
            InteractionKind::Signal,
            workflow_id,
            Some(name),
            to_json(input)?,
        );
        Ok(())
    }

    pub(crate) fn record_query<T: Serialize>(
        &self,
        workflow_id: &str,
        name: &str,
        input: &T,
    ) -> Result<Value> {
        self.record(
            InteractionKind::Query,
            workflow_id,
            Some(name),
            to_json(input)?,
        );
        let key = (workflow_id.to_owned(), name.to_owned());
        self.state().queries.get(&key).cloned().ok_or_else(|| {
            Error::Fake(format!(
                "no query result is configured for {workflow_id}.{name}"
            ))
        })
    }

    pub(crate) fn record_update<T: Serialize>(
        &self,
        workflow_id: &str,
        name: &str,
        input: &T,
    ) -> Result<Value> {
        self.record(
            InteractionKind::Update,
            workflow_id,
            Some(name),
            to_json(input)?,
        );
        let key = (workflow_id.to_owned(), name.to_owned());
        self.state().updates.get(&key).cloned().ok_or_else(|| {
            Error::Fake(format!(
                "no update result is configured for {workflow_id}.{name}"
            ))
        })
    }

    pub(crate) fn record_result(&self, workflow_id: &str) -> Result<Value> {
        self.record(InteractionKind::Result, workflow_id, None, Value::Null);
        self.state()
            .results
            .get(workflow_id)
            .cloned()
            .ok_or_else(|| {
                Error::Fake(format!(
                    "no workflow result is configured for {workflow_id}"
                ))
            })
    }

    pub(crate) fn record_cancel(&self, workflow_id: &str, reason: Option<&str>) {
        self.record(InteractionKind::Cancel, workflow_id, reason, Value::Null);
    }

    fn record(&self, kind: InteractionKind, workflow_id: &str, name: Option<&str>, input: Value) {
        self.state().interactions.push(Interaction {
            kind,
            workflow_id: workflow_id.to_owned(),
            name: name.map(str::to_owned),
            input,
        });
    }
}

fn new_start(
    workflow_type: &str,
    workflow_id: &str,
    task_queue: &str,
    timeouts: &WorkflowStartOptions,
    input: Value,
) -> StartedWorkflow {
    StartedWorkflow {
        workflow_type: workflow_type.to_owned(),
        workflow_id: workflow_id.to_owned(),
        run_id: Some(Uuid::new_v4().to_string()),
        task_queue: task_queue.to_owned(),
        input,
        execution_timeout_seconds: timeouts.execution_timeout_seconds,
        run_timeout_seconds: timeouts.run_timeout_seconds,
    }
}

fn matches(
    interaction: &Interaction,
    kind: InteractionKind,
    workflow_id: &str,
    name: Option<&str>,
    input: Option<&Value>,
) -> bool {
    interaction.kind == kind
        && interaction.workflow_id == workflow_id
        && name.is_none_or(|name| interaction.name.as_deref() == Some(name))
        && input.is_none_or(|input| &interaction.input == input)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::StartOptions;

    fn fake() -> (Arc<DurableWorkflowFake>, DurableWorkflow) {
        let fake = Arc::new(DurableWorkflowFake::new());
        let workflows = DurableWorkflow::with_fake(Arc::clone(&fake), "orders");
        (fake, workflows)
    }

    #[tokio::test]
    async fn records_starts_and_interactions_and_answers_canned_values() {
        let (fake, workflows) = fake();
        let order = workflows
            .start("orders.checkout", json!({ "id": 42 }))
            .await
            .unwrap();
        assert!(order.id().starts_with("orders-checkout-"));
        assert!(order.run_id().is_some());
        workflows
            .start_with(
                "orders.refund",
                json!([7]),
                StartOptions::new().id("refund-7").queue("refunds"),
            )
            .await
            .unwrap();

        fake.set_query_result(order.id(), "status", "approved")
            .set_update_result(order.id(), "rename", json!({ "name": "Taylor" }))
            .set_workflow_result(order.id(), json!({ "total": 100 }));

        order
            .signal("approve", json!({ "by": "taylor" }))
            .await
            .unwrap();
        let status: String = order.query("status", ()).await.unwrap();
        assert_eq!(status, "approved");
        let renamed: Value = workflows
            .update(order.id(), "rename", "Taylor")
            .await
            .unwrap();
        assert_eq!(renamed, json!({ "name": "Taylor" }));
        let result: Value = order.result().await.unwrap();
        assert_eq!(result, json!({ "total": 100 }));
        workflows
            .cancel("refund-7", Some("customer asked"))
            .await
            .unwrap();

        fake.assert_workflow_started("orders.checkout")
            .assert_workflow_started_with("orders.checkout", json!({ "id": 42 }))
            .assert_workflow_started_where("orders.refund", |started| {
                started.workflow_id == "refund-7" && started.task_queue == "refunds"
            })
            .assert_workflow_started_where("orders.checkout", |started| {
                started.task_queue == "orders"
            })
            .assert_workflow_started_times("orders.checkout", 1)
            .assert_workflow_not_started("orders.ship")
            .assert_signal_sent(order.id(), "approve")
            .assert_signal_sent_with(order.id(), "approve", json!({ "by": "taylor" }))
            .assert_signal_not_sent(order.id(), "reject")
            .assert_query_requested(order.id(), "status")
            .assert_query_requested_with(order.id(), "status", ())
            .assert_update_requested_with(order.id(), "rename", "Taylor")
            .assert_result_requested(order.id())
            .assert_cancel_requested("refund-7");
        assert_eq!(fake.started().len(), 2);
        assert_eq!(fake.interactions().len(), 5);
    }

    #[tokio::test]
    async fn unconfigured_answers_are_errors_and_still_recorded() {
        let (fake, workflows) = fake();
        let error = workflows
            .query::<Value, _>("missing", "status", ())
            .await
            .unwrap_err();
        assert!(matches!(error, Error::Fake(_)), "{error}");
        assert!(
            workflows
                .workflow("missing")
                .result::<Value>()
                .await
                .is_err()
        );
        assert!(
            workflows
                .update::<Value, _>("missing", "rename", ())
                .await
                .is_err()
        );
        fake.assert_query_requested("missing", "status")
            .assert_result_requested("missing")
            .assert_update_requested("missing", "rename")
            .assert_nothing_started();
    }

    #[test]
    #[should_panic(expected = "no orders.checkout workflow start matched")]
    fn a_missing_start_fails_the_assertion() {
        DurableWorkflowFake::new().assert_workflow_started("orders.checkout");
    }

    #[tokio::test]
    #[should_panic(expected = "no signal matched order-1.approve")]
    async fn a_signal_with_other_input_fails_the_assertion() {
        let (fake, workflows) = fake();
        workflows.signal("order-1", "approve", 1).await.unwrap();
        fake.assert_signal_sent_with("order-1", "approve", 2);
    }
}
