//! Completes the answers of a mock Server, as the unit tests do. A test names
//! only the fields that it is about.
#![allow(dead_code)]

#[path = "../../src/tests/server_fields.rs"]
mod fields;

/// The parts of the SDK's own module that `fields` uses.
mod wire_time {
    pub(super) use jiff::Timestamp;

    pub(super) fn format_micros(time: Timestamp) -> String {
        format!("{time:.6}")
    }

    pub(super) fn parse_instant(text: &str) -> Option<Timestamp> {
        text.parse().ok()
    }

    pub(super) fn until(later: Timestamp, earlier: Timestamp) -> Option<std::time::Duration> {
        later.duration_since(earlier).try_into().ok()
    }
}

use durable_workflow::{json, Value};
use std::{
    sync::Mutex,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

#[derive(Default)]
pub(crate) struct Tasks(fields::Tasks);

/// The answer to a request that a test doesn't care about. `complete` fills it in.
pub(crate) fn unanswered(path: &str) -> (u16, Value) {
    assert!(
        path.ends_with("/admit") || path.ends_with("/renew-lease"),
        "unexpected request: {path}"
    );
    (404, json!({"message": "not found"}))
}

impl Tasks {
    pub(crate) fn complete(
        &self,
        path: &str,
        request: &Value,
        (status, reply): (u16, Value),
    ) -> (u16, Value) {
        let status = status.to_string();
        let (status, body) = self.0.complete(
            path,
            "default",
            &request.to_string(),
            &status,
            &reply.to_string(),
        );
        (
            status[..3].parse().unwrap(),
            serde_json::from_str(&body).unwrap(),
        )
    }
}
