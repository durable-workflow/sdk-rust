use std::fmt;

/// An error from the Laravel integration.
///
/// It converts into `laravel::Error` with `?`, so handlers and commands that return
/// `laravel::Result` can use the integration directly.
// The SDK's error is returned by value, as the SDK itself does; boxing it would only add a
// step to every match.
#[allow(clippy::large_enum_variant)]
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The Durable Workflow SDK reported an error, such as a transport failure or a failed
    /// workflow. Match on it to handle a specific outcome.
    Sdk(durable_workflow::Error),
    /// The Durable Workflow configuration is invalid.
    Config(String),
    /// A value didn't convert to or from JSON.
    Json(serde_json::Error),
    /// The test fake has no canned value for a query, update or result.
    Fake(String),
    /// The operation needs a handle from [`DurableWorkflow::start`](crate::DurableWorkflow::start).
    Unsupported(String),
}

/// The result type of the Laravel integration.
pub type Result<T> = std::result::Result<T, Error>;

impl Error {
    /// The SDK error, when this error came from the SDK.
    #[must_use]
    pub fn sdk(&self) -> Option<&durable_workflow::Error> {
        match self {
            Self::Sdk(error) => Some(error),
            _ => None,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sdk(error) => write!(f, "{error}"),
            Self::Config(message) => write!(f, "invalid Durable Workflow configuration: {message}"),
            Self::Json(error) => write!(f, "Durable Workflow value conversion failed: {error}"),
            Self::Fake(message) | Self::Unsupported(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Sdk(error) => Some(error),
            Self::Json(error) => Some(error),
            Self::Config(_) | Self::Fake(_) | Self::Unsupported(_) => None,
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
