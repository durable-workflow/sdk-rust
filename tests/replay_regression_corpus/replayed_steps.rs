//! Steps and times that a replay could mistake, recorded live by
//! `tests/replayed_steps_server.rs`.

use super::*;

#[path = "../replayed_steps/mod.rs"]
mod workflows;

pub(super) use workflows::{LEFT, NESTED, STEP_AGAIN, TIME, TWO_SCOPES};

pub(super) fn execute(fixture: &Value) -> Result<Value, String> {
    recording::replay_recording(fixture, workflows::worker)
}
