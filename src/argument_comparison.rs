//! Compare a step's arguments with the recorded ones during replay
//! (durable-workflow/.github#879). All SDKs share the rules, and their cases
//! are in `conformance/argument-comparison` of the `.github` repository.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::fmt::Write as _;
use std::sync::{Arc, Mutex};

use crate::{
    avro_decode, decode_wire_avro_value, normalize_avro_arguments, AvroValue, Error, HistoryEvent,
    ReplayFailure, Result,
};

/// What a running worker does when a replay gives a recorded activity, local
/// activity, or child workflow other arguments than history has, for example
/// because a field of the workflow's input was renamed. Set it with
/// [`crate::Worker::changed_arguments`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum ChangedArguments {
    /// Don't compare them.
    #[default]
    Off,
    /// Log a `tracing` warning once for each step of a run and go on with the
    /// recorded result.
    Warn,
    /// Fail the workflow task with the reason `activity_identity_mismatch`.
    /// The Server then holds the run until it is repaired.
    Block,
}

/// What [`ReplayFailure::expected`] says if arguments changed.
const RECORDED: &str = "the recorded arguments of ";
const BLOCK_REASON: &str = "activity_identity_mismatch";
const SHOWN_DIFFERENCES: usize = 5;
const SHOWN_VALUE: usize = 120;
const REMEMBERED_WARNINGS: usize = 10_000;

/// The steps that a worker has warned about: a run is replayed many times.
#[derive(Debug, Default)]
pub(crate) struct Warned {
    known: HashSet<(String, u64)>,
    order: VecDeque<(String, u64)>,
}

impl Warned {
    fn first(&mut self, step: (String, u64)) -> bool {
        if !self.known.insert(step.clone()) {
            return false;
        }
        self.order.push_back(step);
        if self.order.len() > REMEMBERED_WARNINGS {
            if let Some(oldest) = self.order.pop_front() {
                self.known.remove(&oldest);
            }
        }
        true
    }
}

#[derive(Clone, Debug)]
enum Mode {
    /// A replay test: its error shows the values.
    Test(Arc<BTreeSet<String>>),
    Warn(Arc<Mutex<Warned>>),
    Block,
}

/// What one replay does about changed arguments.
#[derive(Clone, Debug)]
pub(crate) struct Check {
    mode: Mode,
    not_compared: Arc<Mutex<Vec<String>>>,
    /// The position of each recorded activity's schedule in the history.
    schedules: Option<HashMap<u64, usize>>,
    /// The position of each recorded child workflow's schedule in the history.
    child_schedules: Option<HashMap<u64, usize>>,
}

/// One place at which two values differ. `None` is an element that one of two
/// lists doesn't have.
struct Difference {
    path: String,
    recorded: Option<AvroValue>,
    current: Option<AvroValue>,
}

impl Check {
    fn new(mode: Mode) -> Self {
        Self {
            mode,
            not_compared: Arc::default(),
            schedules: None,
            child_schedules: None,
        }
    }

    pub(crate) fn test(accepted: Arc<BTreeSet<String>>) -> Self {
        Self::new(Mode::Test(accepted))
    }

    pub(crate) fn worker(setting: ChangedArguments, warned: &Arc<Mutex<Warned>>) -> Option<Self> {
        match setting {
            ChangedArguments::Off => None,
            ChangedArguments::Warn => Some(Self::new(Mode::Warn(warned.clone()))),
            ChangedArguments::Block => Some(Self::new(Mode::Block)),
        }
    }

    /// The steps whose recorded arguments can't be read.
    pub(crate) fn not_compared(&self) -> Vec<String> {
        self.not_compared
            .lock()
            .map(|steps| steps.clone())
            .unwrap_or_default()
    }

    /// Compare an activity's arguments with its recorded ones.
    pub(crate) fn activity(
        &mut self,
        history: &[HistoryEvent],
        run: (Option<&str>, Option<&str>),
        step: (&str, &str, u64),
        current: &AvroValue,
    ) -> Result<()> {
        let (_, name, sequence) = step;
        if matches!(&self.mode, Mode::Test(accepted) if accepted.contains(name)) {
            return Ok(());
        }
        let schedules = self.schedules.get_or_insert_with(|| {
            history
                .iter()
                .enumerate()
                .filter(|(_, event)| event.event_type == "ActivityScheduled")
                .filter_map(|(index, event)| Some((event.payload["sequence"].as_u64()?, index)))
                .collect()
        });
        let Some(envelope) = schedules
            .get(&sequence)
            .map(|index| &history[*index].payload["activity"]["arguments"])
            .filter(|arguments| !arguments.is_null())
        else {
            return Ok(());
        };
        self.compare_envelope(run, step, envelope, current)
    }

    /// Compare a child workflow's arguments with its recorded ones.
    pub(crate) fn child(
        &mut self,
        history: &[HistoryEvent],
        run: (Option<&str>, Option<&str>),
        step: (&str, u64),
        current: &AvroValue,
    ) -> Result<()> {
        let (name, sequence) = step;
        if matches!(&self.mode, Mode::Test(accepted) if accepted.contains(name)) {
            return Ok(());
        }
        let schedules = self.child_schedules.get_or_insert_with(|| {
            history
                .iter()
                .enumerate()
                .filter(|(_, event)| event.event_type == "ChildWorkflowScheduled")
                .filter_map(|(index, event)| Some((event.payload["sequence"].as_u64()?, index)))
                .collect()
        });
        let Some(&index) = schedules.get(&sequence) else {
            return Ok(());
        };
        let envelope = &history[index].payload["arguments"];
        if envelope.is_null() {
            if let Ok(mut steps) = self.not_compared.lock() {
                steps.push(step_name("child workflow", name, sequence));
            }
            return Ok(());
        }
        self.compare_envelope(run, ("child workflow", name, sequence), envelope, current)
    }

    fn compare_envelope(
        &self,
        run: (Option<&str>, Option<&str>),
        step: (&str, &str, u64),
        envelope: &serde_json::Value,
        current: &AvroValue,
    ) -> Result<()> {
        let (kind, name, sequence) = step;
        let Ok(recorded) = decode_wire_avro_value(envelope, crate::DEFAULT_CODEC) else {
            if let Ok(mut steps) = self.not_compared.lock() {
                steps.push(step_name(kind, name, sequence));
            }
            return Ok(());
        };
        let found = argument_differences(&normalize_avro_arguments(recorded), current);
        if found.is_empty() {
            return Ok(());
        }
        let step = step_name(kind, name, sequence);
        match &self.mode {
            Mode::Test(_) => Err(changed(BLOCK_REASON, &step, name, sequence, &found)),
            Mode::Warn(warned) => {
                let run_id = run.1.unwrap_or_default();
                if warned
                    .lock()
                    .is_ok_and(|mut warned| warned.first((run_id.to_string(), sequence)))
                {
                    tracing::warn!(
                        workflow_id = run.0.unwrap_or_default(),
                        run_id,
                        step,
                        changed_at = paths(&found),
                        "the workflow changed the arguments of a recorded step; the run goes on with the recorded result"
                    );
                }
                Ok(())
            }
            Mode::Block => Err(Error::NonDeterministicReplay(ReplayFailure::new(
                BLOCK_REASON,
                Some(sequence),
                Some(format!("{RECORDED}{step}")),
                Some(format!("other arguments at {}", paths(&found))),
                format!(
                    "The arguments of {step} differ from the recorded ones at {}. Deploy workflow code that passes the recorded arguments, and then repair the run",
                    paths(&found)
                ),
            ))),
        }
    }

    /// Compare a signal's arguments with the recorded ones. Unlike an
    /// activity's, a change always ends the replay, also without a check.
    pub(crate) fn signal(
        check: Option<&Self>,
        name: &str,
        sequence: u64,
        recorded: &AvroValue,
        current: &AvroValue,
    ) -> Result<()> {
        const REASON: &str = "recorded_command_detail_mismatch";
        let found = argument_differences(recorded, current);
        if found.is_empty() {
            return Ok(());
        }
        let step = step_name("signal", name, sequence);
        match check.map(|check| &check.mode) {
            Some(Mode::Test(accepted)) if accepted.contains(name) => Ok(()),
            Some(Mode::Test(_)) => Err(changed(REASON, &step, name, sequence, &found)),
            _ => Err(Error::NonDeterministicReplay(ReplayFailure::new(
                REASON,
                Some(sequence),
                Some(format!("{RECORDED}{step}")),
                Some(format!("other arguments at {}", paths(&found))),
                format!(
                    "the arguments of {step} differ from the recorded ones at {}",
                    paths(&found)
                ),
            ))),
        }
    }
}

fn step_name(kind: &str, name: &str, sequence: u64) -> String {
    format!("{kind} {name:?} (step {sequence})")
}

/// The error of a replay test. It shows the values and how to accept them.
fn changed(reason: &str, step: &str, name: &str, sequence: u64, found: &[Difference]) -> Error {
    let mut text =
        format!("The arguments of {step} differ from the recorded ones (recorded -> now):\n");
    for difference in found.iter().take(SHOWN_DIFFERENCES) {
        let _ = writeln!(
            text,
            "  {}: {} -> {}",
            difference.path,
            shown(difference.recorded.as_ref()),
            shown(difference.current.as_ref())
        );
    }
    if found.len() > SHOWN_DIFFERENCES {
        let _ = writeln!(text, "  and {} more", found.len() - SHOWN_DIFFERENCES);
    }
    let _ = write!(
        text,
        "A renamed input field that is read as empty looks like this. If you changed the arguments on purpose, accept it: WorkflowEnvironment::accept_changed_arguments([{name:?}])"
    );
    Error::NonDeterministicReplay(ReplayFailure::new(
        reason,
        Some(sequence),
        Some(format!("{RECORDED}{step}")),
        Some(format!("other arguments at {}", paths(found))),
        text,
    ))
}

/// The message of changed arguments without the places that differ. A place can
/// have the key of a map, which can be a protected value.
pub(crate) fn without_places(failure: &ReplayFailure) -> Option<String> {
    let step = failure.expected.as_deref()?.strip_prefix(RECORDED)?;
    Some(format!(
        "The arguments of {step} differ from the recorded ones. Deploy workflow code that passes the recorded arguments, and then repair the run"
    ))
}

/// The places that differ, without any value.
fn paths(found: &[Difference]) -> String {
    let mut text = found
        .iter()
        .take(SHOWN_DIFFERENCES)
        .map(|difference| difference.path.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    if found.len() > SHOWN_DIFFERENCES {
        let _ = write!(text, " and {} more", found.len() - SHOWN_DIFFERENCES);
    }
    text
}

fn shown(value: Option<&AvroValue>) -> String {
    let Some(value) = value else {
        return "nothing".into();
    };
    let mut text = String::new();
    write_value(&mut text, value);
    if text.chars().count() > SHOWN_VALUE {
        text = text.chars().take(SHOWN_VALUE).collect();
        text.push('…');
    }
    text
}

fn write_value(text: &mut String, value: &AvroValue) {
    let _ = match value {
        AvroValue::Null => write!(text, "null"),
        AvroValue::Boolean(value) => write!(text, "{value}"),
        AvroValue::Long(value) => write!(text, "{value}"),
        AvroValue::Double(value) => write!(text, "{value:?}"),
        AvroValue::Bytes(value) => write!(text, "{} bytes", value.len()),
        AvroValue::String(value) => write!(text, "{value:?}"),
        AvroValue::Array(items) => {
            text.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    text.push_str(", ");
                }
                avro_decode::on_enough_stack(|| write_value(text, item));
            }
            write!(text, "]")
        }
        AvroValue::Map(entries) => {
            text.push('{');
            for (index, (key, item)) in entries.iter().enumerate() {
                if index > 0 {
                    text.push_str(", ");
                }
                let _ = write!(text, "{key:?}: ");
                avro_decode::on_enough_stack(|| write_value(text, item));
            }
            write!(text, "}}")
        }
    };
}

fn argument_differences(recorded: &AvroValue, current: &AvroValue) -> Vec<Difference> {
    let mut found = Vec::new();
    differences(recorded, current, String::new(), &mut found);
    found
}

/// The order of map keys doesn't matter, a null member equals a missing one,
/// and numbers are equal when their exact values are.
fn differences(
    recorded: &AvroValue,
    current: &AvroValue,
    path: String,
    found: &mut Vec<Difference>,
) {
    let same = match (recorded, current) {
        (AvroValue::Map(left), AvroValue::Map(right)) => {
            for key in left.keys().chain(right.keys()).collect::<BTreeSet<_>>() {
                let left = left.get(key).unwrap_or(&AvroValue::Null);
                let right = right.get(key).unwrap_or(&AvroValue::Null);
                let here = format!("{path}{}", path_step(key));
                avro_decode::on_enough_stack(|| differences(left, right, here, found));
            }
            true
        }
        (AvroValue::Array(left), AvroValue::Array(right)) => {
            for index in 0..left.len().max(right.len()) {
                let here = format!("{path}[{index}]");
                match (left.get(index), right.get(index)) {
                    (Some(left), Some(right)) => {
                        avro_decode::on_enough_stack(|| differences(left, right, here, found));
                    }
                    (left, right) => found.push(Difference {
                        path: here,
                        recorded: left.cloned(),
                        current: right.cloned(),
                    }),
                }
            }
            true
        }
        (AvroValue::Long(left), AvroValue::Double(right))
        | (AvroValue::Double(right), AvroValue::Long(left)) => same_number(*left, *right),
        (AvroValue::Double(left), AvroValue::Double(right)) => left == right,
        _ => recorded == current,
    };
    if !same {
        found.push(Difference {
            path,
            recorded: Some(recorded.clone()),
            current: Some(current.clone()),
        });
    }
}

#[allow(clippy::cast_possible_truncation)]
fn same_number(long: i64, double: f64) -> bool {
    // 2^63: every double below it that has no fraction is an exact i64.
    const LIMIT: f64 = 9_223_372_036_854_775_808.0;
    double.fract() == 0.0 && (-LIMIT..LIMIT).contains(&double) && double as i64 == long
}

fn path_step(key: &str) -> String {
    let mut characters = key.chars();
    let plain = characters
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
        && characters.all(|next| next.is_ascii_alphanumeric() || next == '_');
    if plain {
        format!(".{key}")
    } else {
        format!("[{}]", serde_json::Value::from(key))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    #[test]
    fn arguments_count_as_changed_like_in_every_other_sdk() {
        // A copy of conformance/argument-comparison/cases-v1.json in
        // durable-workflow/.github.
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/shared/argument-comparison-cases-v1.json"
        );
        let shared: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let cases = shared["cases"].as_array().unwrap();
        assert!(!cases.is_empty());
        for case in cases {
            let [recorded, current] = ["recorded_blob", "current_blob"]
                .map(|side| crate::decode_avro_value_blob(case[side].as_str().unwrap()).unwrap());
            for (recorded, current) in [(&recorded, &current), (&current, &recorded)] {
                let found: Vec<_> = argument_differences(recorded, current)
                    .into_iter()
                    .map(|difference| difference.path)
                    .collect();
                assert_eq!(json!(found), case["differences"], "{}", case["name"]);
            }
        }
    }

    #[test]
    fn the_deepest_arguments_fit_on_a_workers_stack() {
        fn nested(wrap: fn(AvroValue) -> AvroValue, innermost: i64) -> AvroValue {
            (1..crate::AvroDecodeLimits::MAX_DEPTH).fold(
                AvroValue::Array(vec![AvroValue::Long(innermost)]),
                |inside, _| wrap(inside),
            )
        }
        let list: fn(AvroValue) -> AvroValue = |inside| AvroValue::Array(vec![inside]);
        let map: fn(AvroValue) -> AvroValue =
            |inside| AvroValue::Map([("a".to_owned(), inside)].into());
        std::thread::Builder::new()
            .stack_size(1024 * 1024)
            .spawn(move || {
                for wrap in [list, map] {
                    let (recorded, current) = (nested(wrap, 1), nested(wrap, 2));
                    assert!(argument_differences(&recorded, &recorded).is_empty());
                    assert_eq!(argument_differences(&recorded, &current).len(), 1);
                    assert_eq!(shown(Some(&recorded)).chars().count(), SHOWN_VALUE + 1);
                }
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn a_step_is_warned_about_once() {
        let mut warned = Warned::default();
        assert!(warned.first(("run".into(), 0)));
        assert!(!warned.first(("run".into(), 0)));
        for sequence in 1..=REMEMBERED_WARNINGS as u64 {
            assert!(warned.first(("run".into(), sequence)));
        }
        assert_eq!(warned.known.len(), REMEMBERED_WARNINGS);
        assert!(warned.first(("run".into(), 0)));
    }
}
