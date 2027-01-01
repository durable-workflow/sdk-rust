//! The code of a workflow is dropped wherever it waits, and the next task runs
//! it again from the start. So a `Drop` in it runs at every wait.

use super::*;
use std::{
    ops::{Deref, DerefMut},
    panic::{catch_unwind, AssertUnwindSafe},
    sync::{
        atomic::{AtomicBool, Ordering},
        PoisonError,
    },
};

/// The running code of a workflow. By the time it is dropped, the SDK has
/// decided what the task does. No `Drop` in it can change that, neither with a
/// step nor with a panic.
pub(super) struct WorkflowCode {
    future: WorkflowFuture,
    context: WorkflowContext,
    workflow_type: String,
    /// Whether the log already tells of a panic. A task can run its code more
    /// than once.
    told: Arc<AtomicBool>,
}

impl WorkflowCode {
    pub(super) fn new(
        future: WorkflowFuture,
        context: &WorkflowContext,
        workflow_type: &str,
        told: &Arc<AtomicBool>,
    ) -> Self {
        Self {
            future,
            context: context.clone(),
            workflow_type: workflow_type.to_owned(),
            told: Arc::clone(told),
        }
    }
}

impl Deref for WorkflowCode {
    type Target = WorkflowFuture;

    fn deref(&self) -> &WorkflowFuture {
        &self.future
    }
}

impl DerefMut for WorkflowCode {
    fn deref_mut(&mut self) -> &mut WorkflowFuture {
        &mut self.future
    }
}

impl Drop for WorkflowCode {
    fn drop(&mut self) {
        let state = || {
            self.context
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
        };
        state().dropped = true;
        let code = std::mem::replace(&mut self.future, Box::pin(std::future::pending()));
        let Err(panic) = catch_unwind(AssertUnwindSafe(|| drop(code))) else {
            return;
        };
        if self.told.swap(true, Ordering::Relaxed) {
            return;
        }
        let panic = task_containment::panic_message(panic.as_ref());
        let (workflow_id, run_id) = {
            let state = state();
            (state.workflow_id.clone(), state.run_id.clone())
        };
        tracing::error!(
            target: "durable_workflow::worker",
            workflow_type = %self.workflow_type,
            workflow_id = workflow_id.as_deref(),
            run_id = run_id.as_deref(),
            panic,
            "a Drop in the code of a workflow panicked while the workflow waits; the run goes on. A workflow's values are dropped at every wait, so their Drop must not panic"
        );
        console::without_subscriber(|| {
            format!(
                "a Drop in workflow {} ({}) panicked while the workflow waits; the run goes on: {panic}",
                self.workflow_type,
                workflow_id.as_deref().unwrap_or("unknown ID"),
            )
        });
    }
}
