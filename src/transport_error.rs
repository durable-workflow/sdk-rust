//! The SDK's own transport error, so the HTTP client is not part of the
//! public API (#505).

use std::fmt;

/// A request that failed before the Server's answer was read: a connection
/// refused, reset or timed out, a request or response body that failed in
/// flight, or a response body that did not decode.
///
/// [`Error::Transport`](crate::Error::Transport) carries it. It displays the
/// HTTP client's message, and its [`source`](std::error::Error::source) is
/// that error's own cause, such as the connection or TLS failure, so an
/// error-chain printer shows each message once, as in 5.x. The cause's type is
/// not part of the SDK's API and may change in any release.
pub struct TransportError(reqwest::Error);

impl TransportError {
    /// Wrap a client error as [`Error::Transport`](crate::Error::Transport).
    /// The SDK deliberately has no public `From<reqwest::Error>` conversion.
    pub(crate) fn error(error: reqwest::Error) -> crate::Error {
        crate::Error::Transport(Self(error))
    }

    /// The request timed out, including the client's overall request timeout.
    pub fn is_timeout(&self) -> bool {
        self.0.is_timeout()
    }

    /// The connection could not be established.
    pub fn is_connect(&self) -> bool {
        self.0.is_connect()
    }

    /// Sending the request failed.
    pub fn is_request(&self) -> bool {
        self.0.is_request()
    }

    /// Reading or writing a request or response body failed.
    pub fn is_body(&self) -> bool {
        self.0.is_body()
    }

    /// A response body could not be decoded.
    pub fn is_decode(&self) -> bool {
        self.0.is_decode()
    }

    /// Whether no complete answer arrived. A connection that breaks while the
    /// HTTP client decodes the body as it streams is a decode error.
    pub(crate) fn unanswered(&self) -> bool {
        self.is_timeout()
            || self.is_connect()
            || self.is_request()
            || self.is_body()
            || self.is_decode()
    }

    /// The HTTP status of the response this error came from, if any.
    pub fn status(&self) -> Option<u16> {
        self.0.status().map(|status| status.as_u16())
    }

    /// The URL of the request, if known.
    pub fn url(&self) -> Option<&str> {
        self.0.url().map(|url| url.as_str())
    }
}

impl fmt::Debug for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.0, f)
    }
}

impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)?;
        if self.is_connect() {
            f.write_str("; can't connect, is the Server running there?")?;
        } else if self.is_decode() {
            f.write_str("; the answer broke off")?;
        }
        Ok(())
    }
}

impl std::error::Error for TransportError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        std::error::Error::source(&self.0)
    }
}
