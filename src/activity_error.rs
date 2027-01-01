#[cfg(feature = "payload-protection")]
use crate::payload_protection::ProtectionError;
use crate::{ActivityFailureCause, AvroValue, Error, Result, Value, DEFAULT_CODEC};
use std::error::Error as StdError;

type ActivityErrorSource = Box<dyn StdError + Send + Sync>;

pub(crate) fn recorded_causes(exception: &Value) -> Option<Vec<ActivityFailureCause<'_>>> {
    let Some(raw) = exception.get("causes") else {
        return Some(Vec::new());
    };
    let records = raw
        .as_array()
        .filter(|records| (1..=8).contains(&records.len()))?;
    let mut causes = Vec::with_capacity(records.len());
    for record in records {
        let fields = record.as_object().filter(|fields| fields.len() == 2)?;
        let failure_type = fields
            .get("type")?
            .as_str()
            .filter(|text| (1..=128).contains(&text.len()))?;
        let message = fields
            .get("message")?
            .as_str()
            .filter(|text| (1..=2048).contains(&text.len()))?;
        causes.push(ActivityFailureCause {
            failure_type,
            message,
        });
    }
    (serde_json::to_vec(raw).ok()?.len() <= 16_384).then_some(causes)
}

/// An application failure returned by an activity handler.
///
/// The exception type is matched by [`crate::ActivityRetryPolicy::non_retryable_error_types()`].
/// Local and remote activities preserve the same type, message and retry marker.
/// Convert this error into [`enum@Error`] with `.into()` when returning it from a handler.
#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
#[error("{message}")]
pub struct ActivityError {
    pub exception_type: String,
    pub message: String,
    pub non_retryable: bool,
}

impl ActivityError {
    /// Create a retryable application failure with a stable application-defined type.
    pub fn new(exception_type: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            exception_type: exception_type.into(),
            message: message.into(),
            non_retryable: false,
        }
    }

    /// Stop retries regardless of the activity's retry policy when set to `true`.
    pub fn non_retryable(mut self, non_retryable: bool) -> Self {
        self.non_retryable = non_retryable;
        self
    }

    /// Attach a Rust cause without replacing this layer's classification.
    pub fn with_source(self, source: impl Into<ActivityErrorSource>) -> ActivityErrorWithContext {
        ActivityErrorWithContext {
            failure: self,
            details: None,
            source: Some(source.into()),
        }
    }

    /// Attach structured Avro details to this layer of an application failure.
    ///
    /// Workers with payload protection enabled omit failure details. Local
    /// activities include details when the Server advertises the terminal
    /// details field and the value fits its size and structure limits.
    pub fn with_details(self, details: AvroValue) -> ActivityErrorWithContext {
        ActivityErrorWithContext {
            failure: self,
            details: Some(details),
            source: None,
        }
    }

    /// The failure an activity worker reports for `error`.
    ///
    /// With payload `protection`, only its type and a fixed text are sent. See
    /// `outcome_message`.
    fn unclassified(error: &Error, fallback_type: &str, protection: bool) -> Self {
        match error {
            Error::ActivityNotRegistered(_) => {
                Self::new("ActivityNotRegistered", error.to_string()).non_retryable(true)
            }
            // Another attempt would meet the same refusal.
            #[cfg(feature = "payload-protection")]
            Error::PayloadProtection(ProtectionError::BoundaryUnsupported) => {
                Self::new(fallback_type, error.to_string()).non_retryable(true)
            }
            Error::Codec(_)
            | Error::HandlerType { .. }
            | Error::ArgumentEncoding { .. }
            | Error::ResultDecoding { .. } => Self::new(
                "ActivityCodecError",
                crate::outcome_message(error, protection),
            )
            .non_retryable(true),
            _ => Self::new(fallback_type, crate::outcome_message(error, protection)),
        }
        .validated()
    }

    // The runtime bounds exception types. Publish a terminal diagnostic rather
    // than losing a leased task to an invalid failure report.
    pub(crate) fn validated(&self) -> Self {
        if self.exception_type.trim().is_empty() || self.exception_type.len() > 255 {
            Self::new(
                "ActivityFailureMetadataError",
                "activity exception type must contain 1 to 255 bytes and not be blank",
            )
            .non_retryable(true)
        } else {
            self.clone()
        }
    }
}

/// An application failure with Avro details, a language-local source, or both.
///
/// When several layers classify a failure, the innermost layer supplies the
/// portable type, message and details. Any classified layer may stop retries.
#[derive(Debug, thiserror::Error)]
#[error("{failure}")]
pub struct ActivityErrorWithContext {
    failure: ActivityError,
    details: Option<AvroValue>,
    #[source]
    source: Option<ActivityErrorSource>,
}

impl ActivityErrorWithContext {
    /// Set the classified layer's details.
    pub fn with_details(mut self, details: AvroValue) -> Self {
        self.details = Some(details);
        self
    }

    /// Set the classified layer's Rust source.
    pub fn with_source(mut self, source: impl Into<ActivityErrorSource>) -> Self {
        self.source = Some(source.into());
        self
    }
}

impl Error {
    /// Preserve an ordinary Rust wrapper returned by an activity handler.
    pub fn activity_handler(source: impl Into<ActivityErrorSource>) -> Self {
        Self::ActivityHandler(source.into())
    }
}

pub(crate) struct ActivityFailureReport<'error> {
    pub metadata: ActivityError,
    pub details: Option<&'error AvroValue>,
    /// Portable causes below the reported layer, immediate cause first.
    pub causes: Vec<(String, String)>,
}

/// The message of an error that ends a workflow or an update.
pub(crate) fn reported_message(error: &Error, message: String, fallback_type: &str) -> String {
    let report = classified_failure(error, fallback_type);
    let failure_type = report.map_or(fallback_type.into(), |r| r.metadata.exception_type);
    crate::failure_causes::reported_message(message, &failure_type)
}

impl<'error> ActivityFailureReport<'error> {
    pub(crate) fn from_error(error: &'error Error, fallback_type: &str, protection: bool) -> Self {
        let Some(mut report) = classified_failure(error, fallback_type) else {
            return Self {
                metadata: ActivityError::unclassified(error, fallback_type, protection),
                details: None,
                causes: if protection {
                    Vec::new()
                } else {
                    crate::failure_causes::portable_chain(error.source())
                },
            };
        };
        let validated = report.metadata.validated();
        // Existing protected workers cannot send activity-failure details.
        if protection || validated != report.metadata {
            report.details = None;
        }
        report.metadata = validated;
        if protection {
            report.metadata.message = crate::PROTECTED_TEXT.into();
            report.causes = Vec::new();
        }
        report.metadata.message = crate::failure_causes::reported_message(
            report.metadata.message,
            &report.metadata.exception_type,
        );
        report
    }

    /// The encoded details. If no payload can hold them, the failure is reported
    /// without them.
    pub(crate) fn details_envelope(&self) -> Option<Value> {
        crate::encode_typed_envelope(self.details?, DEFAULT_CODEC)
            .inspect_err(|error| {
                tracing::warn!(
                    target: "durable_workflow::worker",
                    failure_type = %self.metadata.exception_type,
                    "an activity's failure is reported without its details, because they can't be encoded: {error}"
                );
            })
            .ok()
    }

    /// The remote report, with a bounded `causes` list when the Server
    /// advertised the v1 descriptor (`bounds`) and a portable cause exists.
    pub(crate) fn into_remote_wire(
        self,
        bounds: Option<crate::failure_causes::Bounds>,
    ) -> Result<Value> {
        let causes = bounds.and_then(|bounds| crate::failure_causes::bounded(&self.causes, bounds));
        let mut failure = self.into_wire()?;
        if let Some(causes) = causes {
            failure["causes"] = causes;
        }
        Ok(failure)
    }

    /// The remote report for a handler error. Kept out of line so the
    /// worker's large async poll frames do not grow with these temporaries.
    #[inline(never)]
    pub(crate) fn remote_wire(
        error: &Error,
        fallback_type: &str,
        protection: bool,
        bounds: Option<crate::failure_causes::Bounds>,
    ) -> Result<Value> {
        ActivityFailureReport::from_error(error, fallback_type, protection).into_remote_wire(bounds)
    }

    pub(crate) fn into_wire(self) -> Result<Value> {
        let details = self.details_envelope();
        let mut failure = crate::json!({
            "message": self.metadata.message,
            "type": self.metadata.exception_type,
            "non_retryable": self.metadata.non_retryable,
        });
        if let Some(details) = details {
            failure["details"] = details;
        }
        Ok(failure)
    }
}

/// Whether the report of `error` has details of the application.
#[cfg(feature = "payload-protection")]
pub(crate) fn has_details(error: &Error) -> bool {
    classified_failure(error, "").is_some_and(|report| report.details.is_some())
}

fn classified_failure<'error>(
    error: &'error Error,
    fallback_type: &str,
) -> Option<ActivityFailureReport<'error>> {
    let mut effective = None;
    let mut non_retryable = false;
    let mut cause: &(dyn StdError + 'static) = error;
    // An application-provided source can be cyclic. Bound traversal so such an
    // error cannot keep the worker from settling an activity attempt.
    for _ in 0..128 {
        let classified = match cause.downcast_ref::<Error>() {
            Some(Error::ActivityError(failure)) => Some((failure.clone(), None)),
            Some(Error::ActivityErrorWithContext(context)) => {
                Some((context.failure.clone(), context.details.as_ref()))
            }
            Some(Error::ActivityFailed(failure)) => Some((
                ActivityError::new(
                    failure.exception_type.as_deref().unwrap_or(fallback_type),
                    &failure.message,
                )
                .non_retryable(failure.non_retryable),
                None,
            )),
            _ => cause
                .downcast_ref::<ActivityErrorWithContext>()
                .map(|context| (context.failure.clone(), context.details.as_ref()))
                .or_else(|| {
                    cause
                        .downcast_ref::<ActivityError>()
                        .map(|failure| (failure.clone(), None))
                }),
        };
        if let Some((mut metadata, details)) = classified {
            non_retryable |= metadata.non_retryable;
            metadata.non_retryable = non_retryable;
            effective = Some(ActivityFailureReport {
                metadata,
                details,
                // Causes belong to the innermost classified layer.
                causes: crate::failure_causes::portable_chain(cause.source()),
            });
        }
        let Some(next) = cause.source() else { break };
        cause = next;
    }
    effective
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typed_activity_errors_preserve_application_metadata_in_both_execution_modes() {
        for non_retryable in [false, true] {
            let error: Error = ActivityError::new("PaymentDeclined", "card declined")
                .non_retryable(non_retryable)
                .into();
            for fallback in ["RustActivityFailure", "RustActivityError"] {
                for protection in [false, true] {
                    let failure =
                        ActivityFailureReport::from_error(&error, fallback, protection).metadata;
                    assert_eq!(failure.exception_type, "PaymentDeclined");
                    let told = if protection {
                        crate::PROTECTED_TEXT
                    } else {
                        "card declined"
                    };
                    assert_eq!(failure.message, told);
                    assert_eq!(failure.non_retryable, non_retryable);
                }
            }
        }
    }

    #[test]
    fn protection_withholds_the_text_of_every_failure_but_not_the_type() {
        const VALUE: &str = "secret-4242";
        let serde: Error = serde_json::from_value::<u64>(serde_json::json!(VALUE))
            .unwrap_err()
            .into();
        let codec = Error::Codec(format!("avro_value_type_mismatch: {VALUE}"));
        for (error, exception_type, non_retryable) in [
            (&serde, "RustActivityFailure", false),
            (&codec, "ActivityCodecError", true),
        ] {
            let open =
                ActivityFailureReport::from_error(error, "RustActivityFailure", false).metadata;
            assert_eq!(open.message, error.to_string());
            assert!(open.message.contains(VALUE));
            let withheld =
                ActivityFailureReport::from_error(error, "RustActivityFailure", true).metadata;
            assert!(!withheld.message.contains(VALUE), "{}", withheld.message);
            assert!(withheld.message.contains(crate::PROTECTED_DIAGNOSTIC));
            for failure in [&open, &withheld] {
                assert_eq!(failure.exception_type, exception_type);
                assert_eq!(failure.non_retryable, non_retryable);
            }
        }
        let declined: Error = ActivityError::new("Declined", VALUE)
            .with_source(crate::FailureCause::new("Bank", VALUE))
            .into();
        for (protection, told) in [(false, true), (true, false)] {
            let report =
                ActivityFailureReport::from_error(&declined, "RustActivityFailure", protection);
            assert_eq!(report.metadata.exception_type, "Declined");
            assert_eq!(report.metadata.message.contains(VALUE), told);
            assert_eq!(report.causes.is_empty(), !told);
        }
        // The name of an activity is no value.
        let unregistered = Error::ActivityNotRegistered("orders.charge".into());
        assert_eq!(
            ActivityFailureReport::from_error(&unregistered, "RustActivityFailure", true)
                .metadata
                .message,
            unregistered.to_string()
        );
    }

    #[derive(Debug, thiserror::Error)]
    #[error("failed to post invoice")]
    struct HandlerContext(#[source] Box<dyn StdError + Send + Sync>);

    #[test]
    fn wrapped_activity_failure_uses_inner_fields_and_any_stop_flag() {
        for inner_stops_retries in [false, true] {
            let inner = ActivityError::new("ledger.period_closed", "The ledger period is closed")
                .non_retryable(inner_stops_retries);
            let outer =
                ActivityError::new("billing.invoice_error", "The invoice could not be posted")
                    .non_retryable(!inner_stops_retries);
            let wrapped = if inner_stops_retries {
                outer.with_source(HandlerContext(Box::new(
                    inner.with_details(AvroValue::Long(7)),
                )))
            } else {
                outer
                    .with_details(AvroValue::Long(7))
                    .with_source(HandlerContext(Box::new(inner)))
            };
            let error = Error::activity_handler(HandlerContext(Box::new(wrapped)));

            let cause = error.source().unwrap();
            assert!(cause.is::<HandlerContext>());
            assert!(cause.source().unwrap().is::<ActivityErrorWithContext>());

            let wire = ActivityFailureReport::from_error(&error, "RustActivityFailure", false)
                .into_wire()
                .unwrap();
            assert_eq!(wire["type"], "ledger.period_closed");
            assert_eq!(wire["message"], "The ledger period is closed");
            assert_eq!(wire["non_retryable"], true);
            if inner_stops_retries {
                assert_eq!(
                    wire["details"],
                    crate::json!({"codec":"avro","blob":"wwHioz3/VYAiNwQO"})
                );
            } else {
                assert!(wire.get("details").is_none());
            }

            let protected = ActivityFailureReport::from_error(&error, "RustActivityFailure", true)
                .into_wire()
                .unwrap();
            assert!(protected.get("details").is_none());
            assert_eq!(protected["type"], wire["type"]);
            assert_eq!(protected["non_retryable"], wire["non_retryable"]);
        }
    }

    /// Without a report, the activity would run again and again.
    #[test]
    fn a_failure_is_reported_without_details_that_no_payload_can_hold() {
        for details in [
            AvroValue::Double(f64::NAN),
            AvroValue::Array(vec![AvroValue::Null; 1 << 20]),
        ] {
            let error: Error = ActivityError::new("shop.out_of_stock", "none left")
                .non_retryable(true)
                .with_details(details)
                .into();
            let wire =
                ActivityFailureReport::remote_wire(&error, "RustActivityFailure", false, None);
            assert_eq!(
                wire.unwrap(),
                crate::json!({"message": "none left", "type": "shop.out_of_stock", "non_retryable": true})
            );
        }
    }

    #[test]
    fn an_empty_message_keeps_the_rest_of_the_report() {
        for blank in ["", "   ", "\u{a0}\n"] {
            let error: Error = ActivityError::new("shop.out_of_stock", blank)
                .non_retryable(true)
                .with_details(AvroValue::Long(7))
                .into();
            let wire =
                ActivityFailureReport::remote_wire(&error, "RustActivityFailure", false, None);
            assert_eq!(
                wire.unwrap(),
                crate::json!({
                    "message": "shop.out_of_stock was returned without a message.",
                    "type": "shop.out_of_stock",
                    "non_retryable": true,
                    "details": {"codec": "avro", "blob": "wwHioz3/VYAiNwQO"},
                })
            );
        }
    }

    #[test]
    fn invalid_activity_error_metadata_becomes_a_terminal_failure() {
        for exception_type in [String::new(), " \t".into(), "x".repeat(256)] {
            let failure = ActivityError::new(exception_type, "original message").validated();
            assert_eq!(failure.exception_type, "ActivityFailureMetadataError");
            assert!(failure.non_retryable);
        }
        assert_eq!(
            ActivityError::new("x".repeat(255), "message")
                .validated()
                .exception_type
                .len(),
            255
        );
    }
}
