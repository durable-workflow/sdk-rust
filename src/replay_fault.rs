//! An error that says that the workflow's code no longer fits the history, or
//! that the worker can't read it. It isn't a failure of the step that found it,
//! so the task fails with it, whatever the workflow's code does with the error.

use super::{
    is_payload_replay_fault, workflow_task_integrity_error, Error, Poll, Result, WorkflowContext,
    WorkflowState,
};

impl WorkflowState {
    /// Whether the task already has to fail.
    pub(super) fn task_has_fault(&self) -> bool {
        self.step_fault.is_some() || self.payload_binding_fault.is_some()
    }
}

impl WorkflowContext {
    /// What keeps a query from the state that the replay built. After a value
    /// that can't be encoded, that is the state the failed task left behind.
    pub(super) fn replay_fault(&self) -> Option<Error> {
        let fault = self.take_payload_binding_fault().unwrap_or_else(Some)?;
        let of_the_code = matches!(fault, Error::UnencodableValue(_));
        let of_the_replay =
            is_payload_replay_fault(&fault) || workflow_task_integrity_error(&fault);
        (of_the_replay && !of_the_code).then_some(fault)
    }

    /// What a call returns to the code that awaits it. After a fault the call
    /// stays pending, so that no code of the workflow runs after it.
    pub(super) fn unless_fault<T>(&self, outcome: Poll<Result<T>>) -> Poll<Result<T>> {
        match outcome {
            Poll::Ready(Err(error)) if workflow_task_integrity_error(&error) => {
                match self.state.lock() {
                    Ok(mut state) => {
                        state.refuse_step(error);
                        Poll::Pending
                    }
                    Err(_) => Poll::Ready(Err(error)),
                }
            }
            outcome => outcome,
        }
    }

    /// For tests that poll one call: the fault that it found while it stays
    /// pending.
    #[cfg(test)]
    pub(super) fn outcome_or_fault<T>(&self, outcome: Poll<Result<T>>) -> Poll<Result<T>> {
        match outcome {
            Poll::Pending => match self.take_payload_binding_fault() {
                Ok(None) => Poll::Pending,
                Ok(Some(fault)) | Err(fault) => Poll::Ready(Err(fault)),
            },
            outcome => outcome,
        }
    }

    /// The same for a call that doesn't wait. The workflow's code gets the
    /// error too, and what it does with it is dropped.
    pub(super) fn or_fault<T>(&self, outcome: Result<T>) -> Result<T> {
        if let Err(error) = &outcome {
            let fault = match error {
                Error::NonDeterministicReplay(failure) => {
                    Error::NonDeterministicReplay(failure.clone())
                }
                Error::MissingWorkflowCommandIdentity => Error::MissingWorkflowCommandIdentity,
                Error::CancellationScopeExecutionUnavailable => {
                    Error::CancellationScopeExecutionUnavailable
                }
                _ => return outcome,
            };
            if let Ok(mut state) = self.state.lock() {
                state.refuse_step(fault);
            }
        }
        outcome
    }
}
