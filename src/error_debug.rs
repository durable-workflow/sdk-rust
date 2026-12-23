//! `{:?}` of [`Error`]. The errors of a request to the Server print the readable
//! text of `{}`, because that is what Rust shows when `main` returns an error.
//!
//! All other variants print what `#[derive(Debug)]` would. A workflow can put
//! the `{:?}` text of a failed step into its next step, and a replay compares it.

use crate::Error;
use std::fmt;

impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if matches!(self, Self::Http { .. } | Self::Transport(_)) && !f.alternate() {
            return fmt::Display::fmt(self, f);
        }
        macro_rules! derived {
            ($($(#[$cfg:meta])* $variant:ident
                $(($($item:ident),*))? $({ $($field:ident),* })?;)*) => {
                match self {
                    $($(#[$cfg])* Self::$variant $(($($item),*))? $({ $($field),* })? => {
                        $(return f.debug_tuple(stringify!($variant))$(.field($item))*.finish();)?
                        $(return f.debug_struct(stringify!($variant))
                            $(.field(stringify!($field), $field))*.finish();)?
                        #[allow(unreachable_code)]
                        f.write_str(stringify!($variant))
                    })*
                }
            };
        }
        derived! {
            ReplayClockUnavailable;
            UnsupportedStagedWorkflowPatch { change_id, recorded_version };
            UnsupportedSdkBehaviorFlag { flag_id, turn_sequence };
            Transport(a);
            InvalidBaseUrl;
            InvalidStaticCredential { option };
            InvalidRootCertificates(a);
            InvalidRawRequest(a);
            InvalidPathSegment { field };
            FailureReporting(a);
            Testing(a);
            Pagination(a);
            WorkflowActivityMetadata(a);
            Json(a);
            Http { status, body };
            Codec(a);
            #[cfg(feature = "payload-protection")] PayloadProtection(a);
            QueryFailed(a);
            Protocol(a);
            WorkflowTaskCompletionTooLarge(a);
            WorkflowTaskHistoryLimitExceeded(a);
            NonDeterministicReplay(a);
            UpdateArgumentDecode;
            UpdateReplayFault { sequence, value_kind_mismatch };
            SignalReplayFault { sequence, value_kind_mismatch };
            ChildResultReplayFault { sequence, value_kind_mismatch };
            RecordedExternalPayloadFault { sequence, integrity };
            WorkflowHydrationFaultSettled;
            PayloadTypeMismatch(a);
            ChildWorkflowFailed(a);
            ActivityFailed(a);
            ActivityError(a);
            ActivityErrorWithContext(a);
            ActivityHandler(a);
            NexusOperationFailed(a);
            ParallelFailed(a);
            ParallelGroupPolicyUnavailable(a);
            SagaCompensationFailed(a);
            InvalidParallelGroup(a);
            DurableOperationCancelled(a);
            WorkflowCancellationRequested(a);
            CooperativeCancellationRequested(a);
            CancellationScopeRequested(a);
            WorkflowCommandRejected(a);
            WorkflowFailed(a);
            WorkflowCancelled(a);
            WorkflowTerminated(a);
            WorkflowTimedOut(a);
            ActivityTaskRejected(a);
            ActivityLeaseRenewalUnavailable(a);
            WorkflowNotRegistered(a);
            ActivityNotRegistered(a);
            HandlerType { handler_kind, handler_name, value_kind, rust_type, message };
            ArgumentEncoding { operation, name, source };
            ResultDecoding { operation, name, rust_type, source };
            WorkflowYieldedWithoutCommand;
            ObservationFrontier;
            MissingWorkflowCommandIdentity;
            WorkflowStatePoisoned;
            TimerDurationOverflow;
            InvalidConditionWaitOptions(a);
            InvalidSearchAttributeUpdate(a);
            Timeout;
            ResponseBodyTooLarge { limit_bytes };
            MissingRoleCredentials { role, opposite_role };
            WorkerLoop(a);
            UnsupportedUpdateValidators { workflow_type };
            UpdateRejection(a);
            UpdateValidationUnavailable(a);
            WorkerShutdown { primary, deregistration };
            InvalidChildWorkflowOptions(a);
            InvalidTimeoutCleanup(a);
            TimeoutCleanupNotSupported(a);
            InvalidVersionUsageOptions(a);
            WorkflowVersionUsageUnavailable;
            InvalidVersionUsageResponse(a);
            InvalidScheduleOptions(a);
            InvalidScheduleResponse(a);
            InvalidNamespaceOptions(a);
            InvalidNamespaceResponse(a);
            InvalidMemoUpdate(a);
            WorkflowMemoUpdatesUnavailable;
            SignalExternalWorkflowUnavailable;
            ChildWorkflowExplicitIdUnavailable;
            ServiceOperationsUnavailable;
            InvalidExternalSignal(a);
            UpdateStillPending(a);
            UpdateOutcomeReadsUnavailable;
            SignalWithStartUnavailable;
            UnrecognizedUpdateOutcome { workflow_id, update_id, receipt };
            CooperativeCancellationUnavailable(a);
            CancellationScopeExecutionUnavailable;
            CancellationScopeMemberRefused(a);
            CancelledScopeLoop(a);
            InvalidCooperativeCancellation(a);
            WorkerTokenRefused { route, status, refused_for };
            ActivityExecutionAbandoned(a);
            WorkflowTaskFailed(a);
            WorkflowTaskInterceptor(a);
            InvalidActivityOptions(a);
            InvalidContinueAsNewOptions(a);
            InvalidContinueAsNewTarget;
            ContinueAsNewTargetUnsupported;
            WorkflowStreamDirectivesUnavailable;
            TaskPanicked(a);
            ContinueAsNew(a);
        }
    }
}
