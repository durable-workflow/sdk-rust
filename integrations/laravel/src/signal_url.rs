//! Signed URLs that send one signal to one workflow run, such as an "Approve" link in an email.
//!
//! [`DurableWorkflow::signal_url`] mints the URL with Laravel's URL signing
//! (`laravel::url::temporary_signed_route`, HMAC-SHA256 under `APP_KEY`). The signature covers
//! the workflow ID, run ID, signal name, arguments, request ID and expiry, so a holder can't
//! change any of them. [`routes`] serves the URL:
//!
//! - `GET` shows a confirmation page and sends nothing, so mail scanners and link previews
//!   that fetch the link don't deliver the signal. `HEAD` sends nothing either.
//! - `POST`, from that page's button or from a client, sends the signal to exactly the minted
//!   run with the minted request ID. The Server must deduplicate request IDs
//!   (`capabilities.command_request_keys`, native 3.9.0 and later), so it records one signal
//!   however many times the URL is posted. Against any other Server, `POST` is refused with
//!   `501 Not Implemented` and sends nothing.
//!
//! Every request needs a valid, unexpired signature. The routes also apply a per-client rate
//! limit and a small body limit.

use std::fmt;

use durable_workflow::{Client, Value};
use laravel::container::Inject;
use laravel::http::middleware::{LimitBody, Throttle, ValidateSignature};
use laravel::http::{Request, StatusCode};
use laravel::routing::Router;
use laravel::time::Moment;
use laravel::view::Html;
use serde::Serialize;

use crate::{DurableWorkflow, Error, Result};

/// The path that [`routes`] serves.
pub const SIGNAL_URL_PATH: &str = "/durable-workflow/signal";

/// The largest JSON encoding of a signal URL's arguments, in bytes. URLs travel in emails,
/// logs and browser history, and many servers refuse request lines over 8 KiB.
pub const MAX_SIGNAL_URL_ARGUMENTS_BYTES: usize = 2048;

const WORKFLOW_ID: &str = "workflow_id";
const RUN_ID: &str = "run_id";
const SIGNAL: &str = "signal";
const ARGUMENTS: &str = "arguments";
const REQUEST_ID: &str = "request_id";

/// Register the routes that serve signal URLs. Call it from the application's routing, outside
/// groups that require a session or CSRF token, because the signature is the authorization:
///
/// ```no_run
/// # fn configure() -> laravel::foundation::ApplicationBuilder {
/// laravel::Application::configure().with_routing(|routing, _| {
///     routing.api(durable_workflow_laravel::signal_url::routes);
/// })
/// # }
/// ```
pub fn routes(route: &mut Router) {
    route
        .get(SIGNAL_URL_PATH, confirm)
        .middleware(ValidateSignature)
        .middleware(Throttle::per_minute(30).bucket("durable-workflow-signal-url"));
    route
        .post(SIGNAL_URL_PATH, deliver)
        .middleware(ValidateSignature)
        .middleware(Throttle::per_minute(30).bucket("durable-workflow-signal-url"))
        .middleware(LimitBody::bytes(1024));
}

/// A signal URL to build, returned by [`DurableWorkflow::signal_url`].
#[derive(Clone)]
#[must_use]
pub struct SignalUrl {
    workflow_id: String,
    run_id: String,
    signal: String,
    arguments: String,
    request_id: String,
    expires: Moment,
}

impl SignalUrl {
    /// The request ID that every delivery from this URL sends. It is random per URL, so two
    /// URLs for the same signal are two signals.
    #[must_use]
    pub fn request_id(&self) -> &str {
        &self.request_id
    }

    /// Sign and build the absolute URL.
    ///
    /// # Errors
    ///
    /// Fails when [`routes`] isn't registered, or when there's no `APP_KEY`.
    ///
    /// # Panics
    ///
    /// Panics outside the application, as Laravel's URL helpers do.
    #[track_caller]
    pub fn build(&self) -> laravel::Result<String> {
        laravel::url::temporary_signed_route(
            deliver,
            self.expires,
            [
                (WORKFLOW_ID, self.workflow_id.as_str()),
                (RUN_ID, self.run_id.as_str()),
                (SIGNAL, self.signal.as_str()),
                (ARGUMENTS, self.arguments.as_str()),
                (REQUEST_ID, self.request_id.as_str()),
            ],
        )
    }
}

impl fmt::Debug for SignalUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SignalUrl")
            .field("workflow_id", &self.workflow_id)
            .field("run_id", &self.run_id)
            .field("signal", &self.signal)
            .field("request_id", &self.request_id)
            .finish_non_exhaustive()
    }
}

impl DurableWorkflow {
    /// Whether the Server deduplicates signal request IDs
    /// (`capabilities.command_request_keys`, native Server 3.9.0 and later).
    ///
    /// Signal URLs deliver only when it does: the [`routes`] refuse a `POST` with
    /// `501 Not Implemented` otherwise, because each request would record another
    /// signal. Check it when the application boots to find a mismatch early. The
    /// fake always answers `true`.
    ///
    /// # Errors
    ///
    /// Returns the SDK's error when the Server's cluster information can't be read.
    pub async fn signal_urls_supported(&self) -> Result<bool> {
        self.deduplicates_signal_request_ids().await
    }

    /// A URL that sends the signal `name` with `input` to the run `run_id` of the workflow
    /// `workflow_id`, once, until `expires`: a span from now, such as `3.days()`, or a
    /// [`Moment`].
    ///
    /// ```no_run
    /// # use durable_workflow_laravel::DurableWorkflow;
    /// use laravel::time::ToSpan;
    ///
    /// # fn example(workflows: &DurableWorkflow, id: &str, run_id: &str) -> laravel::Result<()> {
    /// let approve = workflows
    ///     .signal_url(id, run_id, "decide", "approved", 3.days())?
    ///     .build()?;
    /// # Ok(()) }
    /// ```
    ///
    /// Anyone who has the URL can send the signal until it expires, and can read its
    /// arguments, so put no secrets in `input`. The workflow should read the signal with
    /// `ctx.next_signal(name)`, which also returns a signal sent before the workflow reached
    /// the read.
    ///
    /// # Errors
    ///
    /// Fails when `input` doesn't serialize or its JSON is larger than
    /// [`MAX_SIGNAL_URL_ARGUMENTS_BYTES`].
    pub fn signal_url<T: Serialize>(
        &self,
        workflow_id: impl Into<String>,
        run_id: impl Into<String>,
        name: impl Into<String>,
        input: T,
        expires: impl Into<Moment>,
    ) -> Result<SignalUrl> {
        let arguments = serde_json::to_string(&input)?;
        if arguments.len() > MAX_SIGNAL_URL_ARGUMENTS_BYTES {
            return Err(Error::Config(format!(
                "signal URL arguments are {} bytes; the limit is {MAX_SIGNAL_URL_ARGUMENTS_BYTES}",
                arguments.len()
            )));
        }
        Ok(SignalUrl {
            workflow_id: workflow_id.into(),
            run_id: run_id.into(),
            signal: name.into(),
            arguments,
            request_id: Client::generate_signal_request_id(),
            expires: expires.into(),
        })
    }
}

/// The signed parameters of a request, read from the query as it arrived. `ValidateSignature`
/// has already checked them, so they are exactly what the application minted.
struct Signed {
    workflow_id: String,
    run_id: String,
    signal: String,
    arguments: Value,
    request_id: String,
}

fn signed(request: &Request) -> laravel::Result<Signed> {
    let query: Vec<(String, String)> =
        serde_urlencoded::from_str(request.uri().query().unwrap_or_default()).unwrap_or_default();
    let param = |name: &str| -> laravel::Result<String> {
        let mut values = query.iter().filter(|(key, _)| key == name);
        match (values.next(), values.next()) {
            (Some((_, value)), None) => Ok(value.clone()),
            _ => Err(laravel::abort_with(
                StatusCode::BAD_REQUEST,
                "The URL isn't a signal URL.",
            )),
        }
    };
    let arguments = serde_json::from_str(&param(ARGUMENTS)?)
        .map_err(|_| laravel::abort_with(StatusCode::BAD_REQUEST, "The URL isn't a signal URL."))?;
    Ok(Signed {
        workflow_id: param(WORKFLOW_ID)?,
        run_id: param(RUN_ID)?,
        signal: param(SIGNAL)?,
        arguments,
        request_id: param(REQUEST_ID)?,
    })
}

/// Headers the confirmation page sets itself, so it doesn't depend on the application's
/// global security headers.
const CONFIRMATION_HEADERS: [(&str, &str); 5] = [
    ("cache-control", "no-store"),
    ("referrer-policy", "no-referrer"),
    ("x-robots-tag", "noindex"),
    ("x-frame-options", "DENY"),
    (
        "content-security-policy",
        "default-src 'none'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'",
    ),
];

async fn confirm(
    request: Request,
) -> laravel::Result<(StatusCode, [(&'static str, &'static str); 5], Html)> {
    let signed = signed(&request)?;
    // The form posts back to the exact signed path and query, on this origin. Every
    // interpolated value is escaped.
    let action = escape(
        request
            .uri()
            .path_and_query()
            .map_or("", |path_and_query| path_and_query.as_str()),
    );
    let page = format!(
        "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\">\
         <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\
         <title>Confirm</title></head><body><main>\
         <h1>Send \u{201c}{signal}\u{201d}?</h1>\
         <form method=\"post\" action=\"{action}\"><button type=\"submit\">Send</button></form>\
         </main></body></html>",
        signal = escape(&signed.signal),
    );
    Ok((StatusCode::OK, CONFIRMATION_HEADERS, Html::raw(page)))
}

async fn deliver(
    workflows: Inject<DurableWorkflow>,
    request: Request,
) -> laravel::Result<StatusCode> {
    let signed = signed(&request)?;
    // Without command request keys, every POST would record another signal, so
    // the URL would not be single-use. Refuse rather than deliver.
    match workflows.signal_urls_supported().await {
        Ok(true) => {}
        Ok(false) => {
            return Err(laravel::abort_with(
                StatusCode::NOT_IMPLEMENTED,
                "Signal URLs need a Server that deduplicates signal request IDs.",
            ));
        }
        Err(error) => {
            tracing::warn!(
                workflow_id = %signed.workflow_id,
                run_id = %signed.run_id,
                signal = %signed.signal,
                reason = %log_reason(&error),
                "signal URL refused: the Server's capabilities could not be read"
            );
            return Err(laravel::abort_with(
                StatusCode::BAD_GATEWAY,
                "The signal wasn't sent.",
            ));
        }
    }
    match workflows
        .signal_run_with_request_id(
            &signed.workflow_id,
            &signed.run_id,
            &signed.signal,
            signed.arguments,
            &signed.request_id,
        )
        .await
    {
        Ok(()) => Ok(StatusCode::ACCEPTED),
        Err(error) => {
            let status = match error.sdk() {
                Some(sdk) if sdk.is_request_id_conflict() => StatusCode::CONFLICT,
                Some(durable_workflow::Error::Http { status, .. })
                    if status.as_u16() == 404
                        || status.as_u16() == 409
                        || status.as_u16() == 410 =>
                {
                    StatusCode::GONE
                }
                _ => StatusCode::BAD_GATEWAY,
            };
            // The log names the target and the failure, never the arguments or the signature.
            // The caller is unauthenticated, so the response never echoes the Server's error.
            tracing::warn!(
                workflow_id = %signed.workflow_id,
                run_id = %signed.run_id,
                signal = %signed.signal,
                %status,
                reason = %log_reason(&error),
                "signal URL delivery failed"
            );
            Err(laravel::abort_with(status, "The signal wasn't sent."))
        }
    }
}

/// A failure description that leaves out response bodies and codec messages, which can
/// echo the signal's arguments.
fn log_reason(error: &Error) -> String {
    match error.sdk() {
        Some(sdk) if sdk.is_request_id_conflict() => "request_id_conflict".to_owned(),
        Some(durable_workflow::Error::Http { status, .. }) => format!("http {}", status.as_u16()),
        Some(durable_workflow::Error::Codec(_) | durable_workflow::Error::Json(_)) => {
            "payload encoding".to_owned()
        }
        Some(sdk) => sdk.to_string(),
        None => "unexpected integration error".to_owned(),
    }
}

fn escape(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for character in text.chars() {
        match character {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            '"' => escaped.push_str("&quot;"),
            '\'' => escaped.push_str("&#x27;"),
            other => escaped.push(other),
        }
    }
    escaped
}

#[cfg(test)]
mod tests {
    use super::escape;

    #[test]
    fn escape_neutralizes_markup() {
        assert_eq!(
            escape("<a href=\"x\">'&'</a>"),
            "&lt;a href=&quot;x&quot;&gt;&#x27;&amp;&#x27;&lt;/a&gt;"
        );
    }
}
