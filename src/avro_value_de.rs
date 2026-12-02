//! Give typed Serde deserialization the original Avro Value at every field.
use crate::AvroValue;
use serde::de::value::{
    MapAccessDeserializer, MapDeserializer, SeqDeserializer, StringDeserializer,
};
use serde::de::{self, Deserializer, Error as _, IntoDeserializer, Visitor};
use serde_value::DeserializerError;
use std::collections::BTreeMap;

pub(super) struct Decode(pub(super) AvroValue);

impl<'de> Deserializer<'de> for Decode {
    type Error = DeserializerError;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        match self.0 {
            AvroValue::Null => visitor.visit_unit(),
            AvroValue::Boolean(value) => visitor.visit_bool(value),
            AvroValue::Long(value) => visitor.visit_i64(value),
            AvroValue::Double(value) => visitor.visit_f64(value),
            AvroValue::Bytes(value) => visitor.visit_byte_buf(value),
            AvroValue::String(value) => visitor.visit_string(value),
            AvroValue::Array(values) => {
                visitor.visit_seq(SeqDeserializer::new(values.into_iter().map(Decode)))
            }
            AvroValue::Map(values) => visitor.visit_map(map_access(values)),
        }
    }

    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        // PHP encodes an ordinary empty array as a list. A typed Rust map can
        // safely accept that representation because there are no keys to lose.
        if matches!(&self.0, AvroValue::Array(values) if values.is_empty()) {
            return visitor.visit_map(map_access(BTreeMap::new()));
        }
        self.deserialize_any(visitor)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        match self.0 {
            AvroValue::Null => visitor.visit_unit(),
            _ => visitor.visit_some(self),
        }
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        match self.0 {
            AvroValue::String(name) => visitor.visit_enum(StringDeserializer::new(name)),
            AvroValue::Map(values) if values.len() == 1 => {
                visitor.visit_enum(MapAccessDeserializer::new(map_access(values)))
            }
            AvroValue::Map(_) => Err(Self::Error::invalid_value(
                de::Unexpected::Map,
                &"map with a single key",
            )),
            other => Err(Self::Error::invalid_type(
                unexpected(&other),
                &"string or map",
            )),
        }
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 u8 u16 u32 u64 f32 f64 char str string bytes byte_buf
        unit unit_struct seq tuple tuple_struct struct identifier ignored_any
    }
}

impl<'de> IntoDeserializer<'de, DeserializerError> for Decode {
    type Deserializer = Self;

    fn into_deserializer(self) -> Self {
        self
    }
}

fn map_access<'de>(
    values: BTreeMap<String, AvroValue>,
) -> MapDeserializer<'de, impl Iterator<Item = (String, Decode)>, DeserializerError> {
    MapDeserializer::new(values.into_iter().map(|(key, value)| (key, Decode(value))))
}

fn unexpected(value: &AvroValue) -> de::Unexpected<'_> {
    match value {
        AvroValue::Null => de::Unexpected::Unit,
        AvroValue::Boolean(value) => de::Unexpected::Bool(*value),
        AvroValue::Long(value) => de::Unexpected::Signed(*value),
        AvroValue::Double(value) => de::Unexpected::Float(*value),
        AvroValue::Bytes(value) => de::Unexpected::Bytes(value),
        AvroValue::String(value) => de::Unexpected::Str(value),
        AvroValue::Array(_) => de::Unexpected::Seq,
        AvroValue::Map(_) => de::Unexpected::Map,
    }
}

#[cfg(test)]
mod tests {
    use crate::{AvroValue, Error};
    use serde::Deserialize;
    use std::collections::{BTreeMap, HashMap};

    #[test]
    fn only_empty_arrays_can_be_read_as_maps() {
        let empty = AvroValue::Array(vec![]);
        assert!(empty
            .clone()
            .deserialize::<HashMap<String, u8>>()
            .unwrap()
            .is_empty());
        assert!(empty
            .clone()
            .deserialize::<BTreeMap<String, u8>>()
            .unwrap()
            .is_empty());
        assert_eq!(
            empty.deserialize::<serde_json::Value>().unwrap(),
            serde_json::json!([])
        );
        assert!(matches!(
            AvroValue::Array(vec![AvroValue::Long(1)]).deserialize::<HashMap<String, u8>>(),
            Err(Error::Codec(reason)) if reason.starts_with("avro_value_type_mismatch:")
        ));
        assert_eq!(
            AvroValue::from_serialize(&HashMap::<String, u8>::new()).unwrap(),
            AvroValue::Map(BTreeMap::new())
        );
    }

    #[test]
    fn map_targets_in_struct_fields_and_nested_enums_can_read_empty_lists() {
        #[derive(Debug, PartialEq, Deserialize)]
        struct Request {
            tags: HashMap<String, u8>,
            groups: Vec<Option<Group>>,
        }

        #[derive(Debug, PartialEq, Deserialize)]
        enum Group {
            Labels(BTreeMap<String, u8>),
        }

        let empty = AvroValue::Array(vec![]);
        let value = AvroValue::Map(BTreeMap::from([
            ("tags".into(), empty.clone()),
            (
                "groups".into(),
                AvroValue::Array(vec![
                    AvroValue::Map(BTreeMap::from([("Labels".into(), empty)])),
                    AvroValue::Null,
                ]),
            ),
        ]));
        assert_eq!(
            value.deserialize::<Request>().unwrap(),
            Request {
                tags: HashMap::new(),
                groups: vec![Some(Group::Labels(BTreeMap::new())), None],
            }
        );
    }
}
