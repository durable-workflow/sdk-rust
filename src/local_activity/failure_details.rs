use crate::{
    AvroValue, PayloadEnvelope, Value, AVRO_SINGLE_OBJECT_MAGIC, AVRO_VALUE_SCHEMA_FINGERPRINT,
    DEFAULT_CODEC,
};
use base64::{engine::general_purpose::STANDARD, Engine as _};

const MAX_DEPTH: usize = 64;
const MAX_VALUES: usize = 16_384;

pub(super) fn encode(value: &AvroValue, limit: usize) -> Option<Value> {
    let mut envelope = PayloadEnvelope {
        codec: DEFAULT_CODEC.to_owned(),
        blob: String::new(),
    };
    let overhead = serde_json::to_vec(&envelope).ok()?.len();
    // Each group of four base64 characters holds up to three Avro bytes.
    // The alphabet needs no escaping in compact JSON.
    let bytes_limit = (limit.checked_sub(overhead)? / 4) * 3;
    let mut encoder = Encoder {
        bytes: Vec::new(),
        bytes_limit,
        values_left: MAX_VALUES,
    };
    encoder.append(&AVRO_SINGLE_OBJECT_MAGIC)?;
    encoder.append(&AVRO_VALUE_SCHEMA_FINGERPRINT)?;
    encoder.value(value, 0)?;
    envelope.blob = STANDARD.encode(encoder.bytes);
    serde_json::to_value(envelope).ok()
}

struct Encoder {
    bytes: Vec<u8>,
    bytes_limit: usize,
    values_left: usize,
}

impl Encoder {
    fn append(&mut self, bytes: &[u8]) -> Option<()> {
        if bytes.len() > self.bytes_limit - self.bytes.len() {
            return None;
        }
        self.bytes.extend_from_slice(bytes);
        Some(())
    }

    fn long(&mut self, value: i64) -> Option<()> {
        let mut bits = ((value as u64) << 1) ^ ((value >> 63) as u64);
        while bits >= 0x80 {
            self.append(&[((bits & 0x7f) | 0x80) as u8])?;
            bits >>= 7;
        }
        self.append(&[bits as u8])
    }

    fn bytes(&mut self, bytes: &[u8]) -> Option<()> {
        self.long(bytes.len().try_into().ok()?)?;
        self.append(bytes)
    }

    fn value(&mut self, value: &AvroValue, depth: usize) -> Option<()> {
        // The fixed Value record and its wrapper records introduce no wire
        // bytes. Only Value union branches, fields and collection blocks do.
        // Bound logical Values and depth before visiting children.
        if depth > MAX_DEPTH || self.values_left == 0 {
            return None;
        }
        self.values_left -= 1;
        match value {
            AvroValue::Null => self.long(0),
            AvroValue::Boolean(value) => {
                self.long(1)?;
                self.append(&[u8::from(*value)])
            }
            AvroValue::Long(value) => {
                self.long(2)?;
                self.long(*value)
            }
            AvroValue::Double(value) => {
                if !value.is_finite() {
                    return None;
                }
                self.long(3)?;
                self.append(&value.to_le_bytes())
            }
            AvroValue::Bytes(value) => {
                self.long(4)?;
                self.bytes(value)
            }
            AvroValue::String(value) => {
                self.long(5)?;
                self.bytes(value.as_bytes())
            }
            AvroValue::Array(values) => {
                self.long(6)?;
                self.long(values.len().try_into().ok()?)?;
                for child in values {
                    self.value(child, depth + 1)?;
                }
                if values.is_empty() {
                    Some(())
                } else {
                    self.long(0)
                }
            }
            AvroValue::Map(values) => {
                self.long(7)?;
                self.long(values.len().try_into().ok()?)?;
                for (key, child) in values {
                    self.bytes(key.as_bytes())?;
                    self.value(child, depth + 1)?;
                }
                if values.is_empty() {
                    Some(())
                } else {
                    self.long(0)
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_the_common_value_codec_at_the_compact_byte_limit() {
        let value = AvroValue::Map(
            [
                ("empty-array".into(), AvroValue::Array(vec![])),
                ("empty-map".into(), AvroValue::Map(Default::default())),
                (
                    "scalars".into(),
                    AvroValue::Array(vec![
                        AvroValue::Null,
                        AvroValue::Boolean(true),
                        AvroValue::Long(i64::MIN),
                        AvroValue::Long(i64::MAX),
                        AvroValue::Double(-0.0),
                        AvroValue::Bytes(vec![0, 255]),
                        AvroValue::String("é".into()),
                    ]),
                ),
            ]
            .into(),
        );
        let expected = serde_json::to_value(crate::encode_avro_value(&value).unwrap()).unwrap();
        let limit = serde_json::to_vec(&expected).unwrap().len();
        assert_eq!(encode(&value, limit), Some(expected));
        assert!(encode(&value, limit - 1).is_none());
        assert!(encode(&AvroValue::Double(f64::INFINITY), limit).is_none());
    }
}
