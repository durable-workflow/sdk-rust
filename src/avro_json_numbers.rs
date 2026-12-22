//! Preserve `serde_json::Number` when a consumer enables `arbitrary_precision`.
//!
//! That feature sends numbers through Serde as a named struct. Intercept the
//! name before `serde_value` lowers structs and ordinary maps to the same shape.
//!
//! The same wrappers count the arrays and maps open around each value, so a
//! value nested deeper than any SDK decodes is refused before serializing it
//! could overflow the stack (sdk-rust#579).
use crate::avro_decode::{AvroDecodeLimits, NESTING_EXCEEDED};
use crate::AvroValue;
use serde::ser::{self, Error as _, Serialize, Serializer};

const NUMBER: &str = "$serde_json::private::Number";
pub(super) const INTEGER_OVERFLOW: &str =
    "integer_overflow: Avro Value long must be within signed 64-bit range";

/// A value to serialize, with the number of arrays and maps around it.
pub(super) struct Preserve<'a, T: ?Sized>(&'a T, usize);

impl<'a, T: ?Sized> Preserve<'a, T> {
    /// The top-level value of a payload.
    pub(super) fn new(value: &'a T) -> Self {
        Self(value, 0)
    }
}

impl<T: Serialize + ?Sized> Serialize for Preserve<'_, T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(Numbers(serializer, self.1))
    }
}

struct Numbers<S>(S, usize);
/// A container being serialized, with the number of arrays and maps around
/// its items, itself included.
struct Nested<C>(C, usize);

enum Struct<S: Serializer> {
    Ordinary(S::SerializeStruct, usize),
    Number(S, Option<String>),
}

/// The depth of the items of a container that adds `levels` arrays or maps
/// at `depth`. `serde_value` writes an enum variant that holds data as a map
/// from the variant's name to that data, so the variant adds a level of its
/// own. A value nested deeper than any SDK decodes is refused.
fn open<E: ser::Error>(depth: usize, levels: usize) -> Result<usize, E> {
    let depth = depth + levels;
    if depth > AvroDecodeLimits::MAX_DEPTH {
        return Err(E::custom(NESTING_EXCEEDED));
    }
    Ok(depth)
}

macro_rules! delegate_values {
    ($($method:ident($($arg:ident: $ty:ty),*);)*) => {
        $(fn $method(self, $($arg: $ty),*) -> Result<Self::Ok, Self::Error> {
            self.0.$method($($arg),*)
        })*
    };
}

impl<S: Serializer> Serializer for Numbers<S> {
    type Ok = S::Ok;
    type Error = S::Error;
    type SerializeSeq = Nested<S::SerializeSeq>;
    type SerializeTuple = Nested<S::SerializeTuple>;
    type SerializeTupleStruct = Nested<S::SerializeTupleStruct>;
    type SerializeTupleVariant = Nested<S::SerializeTupleVariant>;
    type SerializeMap = Nested<S::SerializeMap>;
    type SerializeStruct = Struct<S>;
    type SerializeStructVariant = Nested<S::SerializeStructVariant>;

    delegate_values! {
        serialize_bool(value: bool);
        serialize_i8(value: i8);
        serialize_i16(value: i16);
        serialize_i32(value: i32);
        serialize_i64(value: i64);
        serialize_i128(value: i128);
        serialize_u8(value: u8);
        serialize_u16(value: u16);
        serialize_u32(value: u32);
        serialize_u64(value: u64);
        serialize_u128(value: u128);
        serialize_f32(value: f32);
        serialize_f64(value: f64);
        serialize_char(value: char);
        serialize_str(value: &str);
        serialize_bytes(value: &[u8]);
        serialize_none();
        serialize_unit();
        serialize_unit_struct(name: &'static str);
        serialize_unit_variant(name: &'static str, index: u32, variant: &'static str);
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<Self::Ok, Self::Error> {
        self.0.serialize_some(&Preserve(value, self.1))
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        name: &'static str,
        value: &T,
    ) -> Result<Self::Ok, Self::Error> {
        self.0
            .serialize_newtype_struct(name, &Preserve(value, self.1))
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        name: &'static str,
        index: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<Self::Ok, Self::Error> {
        let depth = open(self.1, 1)?;
        self.0
            .serialize_newtype_variant(name, index, variant, &Preserve(value, depth))
    }

    fn serialize_seq(self, len: Option<usize>) -> Result<Self::SerializeSeq, Self::Error> {
        let depth = open(self.1, 1)?;
        self.0.serialize_seq(len).map(|inner| Nested(inner, depth))
    }

    fn serialize_tuple(self, len: usize) -> Result<Self::SerializeTuple, Self::Error> {
        let depth = open(self.1, 1)?;
        self.0
            .serialize_tuple(len)
            .map(|inner| Nested(inner, depth))
    }

    fn serialize_tuple_struct(
        self,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleStruct, Self::Error> {
        let depth = open(self.1, 1)?;
        self.0
            .serialize_tuple_struct(name, len)
            .map(|inner| Nested(inner, depth))
    }

    fn serialize_tuple_variant(
        self,
        name: &'static str,
        index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleVariant, Self::Error> {
        let depth = open(self.1, 2)?;
        self.0
            .serialize_tuple_variant(name, index, variant, len)
            .map(|inner| Nested(inner, depth))
    }

    fn serialize_map(self, len: Option<usize>) -> Result<Self::SerializeMap, Self::Error> {
        let depth = open(self.1, 1)?;
        self.0.serialize_map(len).map(|inner| Nested(inner, depth))
    }

    fn serialize_struct(
        self,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStruct, Self::Error> {
        if name == NUMBER && len == 1 {
            Ok(Struct::Number(self.0, None))
        } else {
            let depth = open(self.1, 1)?;
            self.0
                .serialize_struct(name, len)
                .map(|inner| Struct::Ordinary(inner, depth))
        }
    }

    fn serialize_struct_variant(
        self,
        name: &'static str,
        index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStructVariant, Self::Error> {
        let depth = open(self.1, 2)?;
        self.0
            .serialize_struct_variant(name, index, variant, len)
            .map(|inner| Nested(inner, depth))
    }

    fn is_human_readable(&self) -> bool {
        self.0.is_human_readable()
    }
}

macro_rules! delegate_sequence {
    ($trait:ident, $field:ident) => {
        impl<C: ser::$trait> ser::$trait for Nested<C> {
            type Ok = C::Ok;
            type Error = C::Error;

            fn $field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Self::Error> {
                self.0.$field(&Preserve(value, self.1))
            }

            fn end(self) -> Result<Self::Ok, Self::Error> {
                self.0.end()
            }
        }
    };
}

delegate_sequence!(SerializeSeq, serialize_element);
delegate_sequence!(SerializeTuple, serialize_element);
delegate_sequence!(SerializeTupleStruct, serialize_field);
delegate_sequence!(SerializeTupleVariant, serialize_field);

impl<C: ser::SerializeMap> ser::SerializeMap for Nested<C> {
    type Ok = C::Ok;
    type Error = C::Error;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), Self::Error> {
        self.0.serialize_key(&Preserve(key, self.1))
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Self::Error> {
        self.0.serialize_value(&Preserve(value, self.1))
    }

    fn end(self) -> Result<Self::Ok, Self::Error> {
        self.0.end()
    }
}

impl<S: Serializer> ser::SerializeStruct for Struct<S> {
    type Ok = S::Ok;
    type Error = S::Error;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), S::Error> {
        match self {
            Self::Ordinary(fields, depth) => {
                ser::SerializeStruct::serialize_field(fields, key, &Preserve(value, *depth))
            }
            Self::Number(_, text) => {
                if key != NUMBER || text.is_some() {
                    return Err(S::Error::custom("invalid serde_json number field"));
                }
                match serde_value::to_value(value).map_err(S::Error::custom)? {
                    serde_value::Value::String(value) => *text = Some(value),
                    _ => return Err(S::Error::custom("invalid serde_json number value")),
                }
                Ok(())
            }
        }
    }

    fn end(self) -> Result<S::Ok, S::Error> {
        match self {
            Self::Ordinary(fields, _) => ser::SerializeStruct::end(fields),
            Self::Number(serializer, Some(text)) => serialize_number(serializer, &text),
            Self::Number(_, None) => Err(S::Error::custom("missing serde_json number value")),
        }
    }
}

impl<C: ser::SerializeStructVariant> ser::SerializeStructVariant for Nested<C> {
    type Ok = C::Ok;
    type Error = C::Error;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), Self::Error> {
        self.0.serialize_field(key, &Preserve(value, self.1))
    }

    fn end(self) -> Result<Self::Ok, Self::Error> {
        self.0.end()
    }
}

fn serialize_number<S: Serializer>(serializer: S, text: &str) -> Result<S::Ok, S::Error> {
    let number = text
        .parse::<serde_json::Number>()
        .map_err(S::Error::custom)?;
    if fractional(text) {
        // Reuse Avro's existing finite-double check for out-of-range exponents.
        serializer.serialize_f64(number.as_f64().unwrap_or(f64::INFINITY))
    } else {
        serializer.serialize_i64(
            number
                .as_i64()
                .ok_or_else(|| S::Error::custom(INTEGER_OVERFLOW))?,
        )
    }
}

fn fractional(text: &str) -> bool {
    text.bytes().any(|byte| matches!(byte, b'.' | b'e' | b'E'))
}

/// The number that a recorded value holds in an old wire form: older Rust SDKs
/// could store a JSON number as Serde's private one-field map. Only comparisons
/// with recorded arguments accept it.
pub(super) fn recorded_number(recorded: &AvroValue) -> Option<AvroValue> {
    let AvroValue::Map(entries) = recorded else {
        return None;
    };
    let (1, Some(AvroValue::String(text))) = (entries.len(), entries.get(NUMBER)) else {
        return None;
    };
    let number = text.parse::<serde_json::Number>().ok()?;
    if fractional(text) {
        number.as_f64().map(AvroValue::Double)
    } else {
        number.as_i64().map(AvroValue::Long)
    }
}

/// Match arguments recorded by exact-comparison replay paths.
pub(super) fn matches_recorded(recorded: &AvroValue, current: &AvroValue) -> bool {
    match (recorded, current) {
        (AvroValue::Array(recorded), AvroValue::Array(current)) => {
            recorded.len() == current.len()
                && recorded
                    .iter()
                    .zip(current)
                    .all(|(recorded, current)| matches_recorded(recorded, current))
        }
        (AvroValue::Map(recorded), AvroValue::Map(current)) => {
            recorded.len() == current.len()
                && recorded.iter().zip(current).all(
                    |((recorded_key, recorded), (current_key, current))| {
                        recorded_key == current_key && matches_recorded(recorded, current)
                    },
                )
        }
        (AvroValue::Map(recorded), AvroValue::Long(_) | AvroValue::Double(_))
            if recorded.len() == 1 =>
        {
            let Some(AvroValue::String(text)) = recorded.get(NUMBER) else {
                return false;
            };
            let Ok(number) = text.parse::<serde_json::Number>() else {
                return false;
            };
            match current {
                AvroValue::Long(value) if !fractional(text) => number.as_i64() == Some(*value),
                AvroValue::Double(value) if fractional(text) => number
                    .as_f64()
                    .is_some_and(|previous| previous.to_bits() == value.to_bits()),
                _ => false,
            }
        }
        _ => recorded == current,
    }
}

#[cfg(test)]
mod tests {
    use super::{matches_recorded, NUMBER};
    use crate::{json, AvroValue, Error};
    use serde::Serialize;
    use std::collections::BTreeMap;

    #[test]
    fn json_numbers_and_literal_maps_keep_their_avro_types() {
        #[derive(Serialize)]
        struct Payload {
            values: Option<(serde_json::Value, serde_json::Number)>,
        }

        let inputs = Payload {
            values: Some((
                json!({
                    "zero": 0,
                    "minimum": i64::MIN,
                    "maximum": i64::MAX,
                    "fraction": 1.5,
                    "literal": { NUMBER: "0" },
                }),
                "1.5e3".parse().unwrap(),
            )),
        };
        let values = AvroValue::Array(vec![
            AvroValue::Map(BTreeMap::from([
                ("zero".into(), AvroValue::Long(0)),
                ("minimum".into(), AvroValue::Long(i64::MIN)),
                ("maximum".into(), AvroValue::Long(i64::MAX)),
                ("fraction".into(), AvroValue::Double(1.5)),
                (
                    "literal".into(),
                    AvroValue::Map(BTreeMap::from([(
                        NUMBER.into(),
                        AvroValue::String("0".into()),
                    )])),
                ),
            ])),
            AvroValue::Double(1_500.0),
        ]);
        assert_eq!(
            AvroValue::from_serialize(&inputs).unwrap(),
            AvroValue::Map(BTreeMap::from([("values".into(), values)])),
        );
    }

    #[test]
    fn json_numbers_use_the_existing_numeric_failures() {
        for text in [
            "9223372036854775808",
            "18446744073709551616",
            "-9223372036854775809",
        ] {
            let number: serde_json::Number = text.parse().unwrap();
            // The ordinary serde_json parser rounds integers outside its own
            // range to doubles. The arbitrary-precision parser retains them.
            if number.to_string() == text {
                assert!(
                    matches!(AvroValue::from_serialize(&number),
                    Err(Error::Codec(reason)) if reason.starts_with("integer_overflow:")),
                    "{text}"
                );
            }
        }
        if let Ok(number) = "1e9999".parse::<serde_json::Number>() {
            assert!(matches!(AvroValue::from_serialize(&number),
                Err(Error::Codec(reason)) if reason.starts_with("non_finite_float:")));
        }
    }

    #[test]
    fn legacy_json_number_maps_match_only_the_same_avro_number_on_replay() {
        let legacy = |text: &str| {
            AvroValue::Array(vec![AvroValue::Map(BTreeMap::from([(
                NUMBER.into(),
                AvroValue::String(text.into()),
            )]))])
        };
        assert!(matches_recorded(
            &legacy("0"),
            &AvroValue::Array(vec![AvroValue::Long(0)])
        ));
        assert!(matches_recorded(
            &legacy("-0.0"),
            &AvroValue::Array(vec![AvroValue::Double(-0.0)])
        ));
        assert!(!matches_recorded(
            &legacy("-0.0"),
            &AvroValue::Array(vec![AvroValue::Double(0.0)])
        ));
        assert!(!matches_recorded(
            &legacy("0"),
            &AvroValue::Array(vec![AvroValue::Double(0.0)])
        ));
        assert!(!matches_recorded(
            &legacy("1"),
            &AvroValue::Array(vec![AvroValue::Long(0)])
        ));
    }
}
