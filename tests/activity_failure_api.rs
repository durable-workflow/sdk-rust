//! `ActivityFailure` is `#[non_exhaustive]` from 6.0.0 (#505): a caller
//! builds one with `ActivityFailure::new` and assigns any other field, so a
//! later minor can add fields without breaking it.

use durable_workflow::{ActivityFailure, ActivityFailureKind, LeaseLossReason};
use serde_json::json;

fn literal(exception_type: Option<&str>, exception_class: Option<&str>) -> ActivityFailure {
    let mut failure = ActivityFailure::new(ActivityFailureKind::Failed, "internal", "lost");
    failure.activity_execution_id = Some("activity-1".to_string());
    failure.activity_attempt_id = Some("attempt-1".to_string());
    failure.activity_type = Some("echo".to_string());
    failure.attempt_number = Some(1);
    failure.failure_category = Some("internal".to_string());
    failure.exception_type = exception_type.map(str::to_string);
    failure.exception_class = exception_class.map(str::to_string);
    failure.exception = Some(json!({"message": "lost"}));
    failure
}

#[test]
fn activity_failure_is_built_with_new_and_field_assignment() {
    let released = literal(Some("worker_lost"), Some("ActivityWorkerLost"));
    assert_eq!(
        released.lease_loss_reason(),
        Some(LeaseLossReason::WorkerLost)
    );
    let expired = literal(
        None,
        Some("Workflow\\V2\\Exceptions\\ActivityLeaseExpiredException"),
    );
    assert_eq!(
        expired.lease_loss_reason(),
        Some(LeaseLossReason::LeaseExpired)
    );
    assert_eq!(literal(Some("Declined"), None).lease_loss_reason(), None);
}
