//! Writes binary Avro Value payloads. [`frame`] checks a value and writes it
//! in one pass, without recursion.

use crate::avro_decode::{
    walk, Check, Step, BRANCH_ARRAY, BRANCH_BOOLEAN, BRANCH_BYTES, BRANCH_DOUBLE, BRANCH_LONG,
    BRANCH_MAP, BRANCH_NULL, BRANCH_STRING,
};
use crate::{
    avro_decode_limits, AvroValue, Result, AVRO_SINGLE_OBJECT_MAGIC, AVRO_VALUE_SCHEMA_FINGERPRINT,
};

/// The frame of `value`, or the error of [`Check`].
///
/// A map's entries are written in the order of their keys.
pub(crate) fn frame(value: &AvroValue) -> Result<Vec<u8>> {
    let mut check = Check::new(avro_decode_limits());
    let mut frame = header();
    walk(value, |step| {
        match step {
            Step::Value(value, around) => {
                check.value(value, around)?;
                begin(&mut frame, value);
            }
            Step::Key(key) => bytes(&mut frame, key.as_bytes()),
            Step::End => long(&mut frame, 0),
        }
        Ok(())
    })?;
    Ok(frame)
}

/// Writes a value, but of an array or map only what comes before its items.
fn begin(out: &mut Vec<u8>, value: &AvroValue) {
    match value {
        AvroValue::Null => long(out, BRANCH_NULL),
        AvroValue::Boolean(value) => {
            long(out, BRANCH_BOOLEAN);
            out.push(u8::from(*value));
        }
        AvroValue::Long(value) => {
            long(out, BRANCH_LONG);
            long(out, *value);
        }
        AvroValue::Double(value) => {
            long(out, BRANCH_DOUBLE);
            out.extend_from_slice(&value.to_le_bytes());
        }
        AvroValue::Bytes(value) => {
            long(out, BRANCH_BYTES);
            bytes(out, value);
        }
        AvroValue::String(value) => {
            long(out, BRANCH_STRING);
            bytes(out, value.as_bytes());
        }
        AvroValue::Array(items) => {
            long(out, BRANCH_ARRAY);
            count(out, items.len());
        }
        AvroValue::Map(entries) => {
            long(out, BRANCH_MAP);
            count(out, entries.len());
        }
    }
}

/// What every frame of a Value starts with.
pub(crate) fn header() -> Vec<u8> {
    [
        &AVRO_SINGLE_OBJECT_MAGIC[..],
        &AVRO_VALUE_SCHEMA_FINGERPRINT,
    ]
    .concat()
}

pub(crate) fn long(out: &mut Vec<u8>, value: i64) {
    let mut left = ((value << 1) ^ (value >> 63)) as u64;
    while left >= 0x80 {
        out.push(left as u8 | 0x80);
        left >>= 7;
    }
    out.push(left as u8);
}

/// Writes a bytes value, a string or a map key.
pub(crate) fn bytes(out: &mut Vec<u8>, content: &[u8]) {
    long(out, content.len() as i64);
    out.extend_from_slice(content);
}

/// Writes how many items an array or map has. They follow in one block, and a
/// zero ends the array or map. An empty one has only the zero.
pub(crate) fn count(out: &mut Vec<u8>, items: usize) {
    if items > 0 {
        long(out, items as i64);
    }
}
