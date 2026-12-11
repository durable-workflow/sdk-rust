use std::fmt;

use crate::DurableWorkflowConfig;
use crate::config::is_loopback;

/// An error from the Laravel integration.
///
/// It converts into `laravel::Error` with `?`, so handlers and commands that return
/// `laravel::Result` can use the integration directly.
// The SDK's error is returned by value, as the SDK itself does; boxing it would only add a
// step to every match.
#[allow(clippy::large_enum_variant)]
#[non_exhaustive]
pub enum Error {
    /// The Durable Workflow SDK reported an error, such as a transport failure or a failed
    /// workflow. Match on it to handle a specific outcome.
    Sdk(durable_workflow::Error),
    /// The runtime was unreachable or rejected authentication.
    Runtime {
        /// A configuration diagnostic for the application or worker.
        message: String,
        /// The original SDK error, available for programmatic inspection.
        sdk_error: durable_workflow::Error,
    },
    /// An active run reserves this workflow ID for a different workflow type.
    WorkflowIdReservedForType {
        /// The ID supplied by the caller.
        workflow_id: String,
        /// The type of the active run.
        reserved_type: String,
        /// The type the caller asked to start.
        requested_type: String,
    },
    /// The Durable Workflow configuration is invalid.
    Config(String),
    /// A value didn't convert to or from JSON.
    Json(serde_json::Error),
    /// The test fake has no canned value for a query, update or result.
    Fake(String),
}

/// The result type of the Laravel integration.
pub type Result<T> = std::result::Result<T, Error>;

impl Error {
    pub(crate) fn check_start_once_type(
        workflow_id: &str,
        reserved_type: &str,
        requested_type: &str,
    ) -> Result<()> {
        if reserved_type != requested_type {
            return Err(Self::WorkflowIdReservedForType {
                workflow_id: workflow_id.to_owned(),
                reserved_type: reserved_type.to_owned(),
                requested_type: requested_type.to_owned(),
            });
        }
        Ok(())
    }

    /// The SDK error, when this error came from the SDK.
    #[must_use]
    pub fn sdk(&self) -> Option<&durable_workflow::Error> {
        match self {
            Self::Sdk(error)
            | Self::Runtime {
                sdk_error: error, ..
            } => Some(error),
            _ => None,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sdk(error) => write!(f, "{error}"),
            Self::Runtime { message, .. } => f.write_str(message),
            Self::WorkflowIdReservedForType {
                workflow_id,
                reserved_type,
                requested_type,
            } => write!(
                f,
                "Workflow instance {workflow_id:?} is reserved for durable type {reserved_type:?} and cannot be reused for {requested_type:?}"
            ),
            Self::Config(message) => write!(f, "invalid Durable Workflow configuration: {message}"),
            Self::Json(error) => write!(f, "Durable Workflow value conversion failed: {error}"),
            Self::Fake(message) => f.write_str(message),
        }
    }
}

impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sdk(error) => f.debug_tuple("Sdk").field(error).finish(),
            Self::Runtime { message, .. } => {
                f.debug_struct("Runtime").field("message", message).finish()
            }
            Self::WorkflowIdReservedForType {
                workflow_id,
                reserved_type,
                requested_type,
            } => f
                .debug_struct("WorkflowIdReservedForType")
                .field("workflow_id", workflow_id)
                .field("reserved_type", reserved_type)
                .field("requested_type", requested_type)
                .finish(),
            Self::Config(message) => f.debug_tuple("Config").field(message).finish(),
            Self::Json(error) => f.debug_tuple("Json").field(error).finish(),
            Self::Fake(message) => f.debug_tuple("Fake").field(message).finish(),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Sdk(error) => Some(error),
            Self::Json(error) => Some(error),
            // Laravel includes this chain in logs and debug responses. The
            // SDK error can contain the entire remote response or request URL.
            Self::Runtime { .. }
            | Self::WorkflowIdReservedForType { .. }
            | Self::Config(_)
            | Self::Fake(_) => None,
        }
    }
}

/// Configuration safe to include in a runtime error.
pub(crate) struct RuntimeContext {
    endpoint: String,
    namespace: String,
    loopback: bool,
    credential_variable: &'static str,
}

impl RuntimeContext {
    pub(crate) fn client(config: &DurableWorkflowConfig) -> Self {
        Self::new(config, "DURABLE_WORKFLOW_CLIENT_TOKEN")
    }

    pub(crate) fn worker(config: &DurableWorkflowConfig) -> Self {
        Self::new(config, "DURABLE_WORKFLOW_WORKER_TOKEN")
    }

    fn new(config: &DurableWorkflowConfig, credential_variable: &'static str) -> Self {
        let url = config.parsed_runtime_url();
        let loopback = url.as_ref().is_some_and(is_loopback);
        let endpoint = url.map_or_else(
            || "<invalid runtime URL>".to_owned(),
            |mut url| {
                let _ = url.set_username("");
                let _ = url.set_password(None);
                url.set_query(None);
                url.set_fragment(None);
                url.as_str().trim_end_matches('/').to_owned()
            },
        );
        Self {
            endpoint,
            namespace: config.namespace.clone(),
            loopback,
            credential_variable,
        }
    }

    pub(crate) fn report(&self, source: durable_workflow::Error) -> Error {
        use durable_workflow::Error as SdkError;

        let status = match &source {
            SdkError::Http { status, .. } => Some(status.as_u16()),
            SdkError::Protocol(error) => Some(error.status),
            SdkError::QueryFailed(error) => Some(error.status),
            _ => None,
        };
        let message = match status {
            Some(status @ (401 | 403)) => {
                let hint = if self.loopback {
                    " The dw server:start-dev command uses dev-token by default."
                } else {
                    ""
                };
                format!(
                    "Durable Workflow runtime {} rejected authentication for namespace {:?} (HTTP {status}). Check {} or the shared DURABLE_WORKFLOW_AUTH_TOKEN.{hint}",
                    self.endpoint, self.namespace, self.credential_variable,
                )
            }
            _ if matches!(&source, SdkError::Transport(error) if error.is_connect()) => {
                let hint = if self.loopback {
                    "Run dw server:start-dev or check DURABLE_WORKFLOW_SERVER_URL."
                } else {
                    "Check DURABLE_WORKFLOW_SERVER_URL and the runtime's network availability."
                };
                format!(
                    "Cannot connect to Durable Workflow runtime {}. {hint}",
                    self.endpoint
                )
            }
            _ => return Error::Sdk(source),
        };
        Error::Runtime {
            message,
            sdk_error: source,
        }
    }
}

impl From<durable_workflow::Error> for Error {
    fn from(error: durable_workflow::Error) -> Self {
        Self::Sdk(error)
    }
}

impl From<serde_json::Error> for Error {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runtime_diagnostic_keeps_the_endpoint_and_redacts_url_credentials() {
        let config = DurableWorkflowConfig {
            runtime_url: "https://example-user:example-password@runtime.example/namespace?key=example-query#example-fragment".into(),
            namespace: "orders".into(),
            ..DurableWorkflowConfig::default()
        };
        let error = RuntimeContext::worker(&config).report(durable_workflow::Error::Http {
            status: 403u16.try_into().unwrap(),
            body: "example-body".into(),
        });
        let message = error.to_string();
        assert!(message.contains("https://runtime.example/namespace"));
        assert!(message.contains("DURABLE_WORKFLOW_WORKER_TOKEN"));
        assert!(message.contains("DURABLE_WORKFLOW_AUTH_TOKEN"));
        assert!(message.contains("orders"));
        for sensitive in [
            "example-user",
            "example-password",
            "example-query",
            "example-fragment",
            "example-body",
            "dev-token",
        ] {
            assert!(!message.contains(sensitive));
            assert!(!format!("{error:?}").contains(sensitive));
        }
        assert!(error.sdk().is_some());
        let report: laravel::Error = error.into();
        assert_eq!(
            report.chain().map(ToString::to_string).collect::<Vec<_>>(),
            [message]
        );
    }
}
