//! Server-free workflow replay and in-process workflow/activity tests.

mod environment;
mod history;
mod portable_history;
mod run;
mod runner;

pub use environment::{ReplayReport, SentSignal, WorkflowEnvironment};
pub use history::{HistoryExportRevision, WorkflowHistory};

/// A testing input or execution limit that prevents a trustworthy result.
#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum TestingError {
    #[error("invalid or incomplete workflow history: {0}")]
    InvalidHistory(String),
    #[error("in-process workflow testing does not support command {0:?}")]
    UnsupportedCommand(String),
    #[error("in-process workflow testing exceeded its {0}-step limit")]
    StepLimit(usize),
    #[error("workflow is waiting without a resolvable test operation")]
    WorkflowBlocked,
    #[error("the workflow waits for {0}, and nothing in this test ends the wait; send a signal with `signal` or `signal_after` before `run_workflow`")]
    Waiting(String),
    #[error("the activity {activity:?} failed {failures} times in a row, and nothing else ends the wait; its retry policy has no limit: name one with `ActivityRetryPolicy::new`, or mark the error with `non_retryable(true)`: {message}")]
    ActivityKeepsFailing {
        activity: String,
        failures: usize,
        message: String,
    },
    #[error("the Server can't race {0}; see the pairs that it supports: https://durable-workflow.com/docs/features/concurrency#selection-pairs")]
    UnsupportedRace(String),
    #[error("the cleanup did not end in time: it still waits for {0}")]
    CleanupTimedOut(String),
    #[error("no mock for the child workflow {0:?}; add one with `mock_child_workflow`")]
    MissingChildMock(String),
    #[error("the run can only clean up on a worker with `cooperative_cancellation(true)`; create the environment with `WorkflowEnvironment::from_worker`")]
    CooperativeCancellationRequired,
    #[error("in-process workflow testing can't cancel a scope, or a run that waits inside one; test the cancellation and its cleanup against a Server")]
    ScopeCancellation,
}
