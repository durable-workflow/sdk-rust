//! The types that a workflow declares for a signal's arguments.
//!
//! Each argument's type asks Serde for the kind of value that it reads. That
//! kind goes to the Server, which refuses a signal of another kind when it's
//! sent. The worker checks what the Server can't: encrypted arguments, and
//! whether they really bind to the declared types.

use super::*;
use serde::{de, forward_to_deserialize_any, Deserializer};

/// The argument list of a signal, for
/// [`Worker::declare_workflow_signal`]: a tuple with one type for each argument,
/// `()` for none, or `Vec<T>` for any number of one type. `Vec<Value>` takes any
/// arguments. [`WorkflowContext::wait_signal_as`] reads the same tuple or `Vec`.
pub trait SignalTypes: sealed::Parameters {}

impl<T: sealed::Parameters> SignalTypes for T {}

mod sealed {
    pub trait Parameters {
        fn parameters() -> Vec<super::Parameter>;
        fn bind(arguments: Vec<crate::AvroValue>) -> bool;
    }
}

/// What a workflow declares for one signal.
#[derive(Clone, Debug)]
pub(super) struct SignalDeclaration {
    parameters: Vec<Parameter>,
    bind: fn(Vec<AvroValue>) -> bool,
}

/// What the Server and the worker check about an argument.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Parameter {
    /// A type of the Server's command contracts. `mixed` takes any value.
    kind: &'static str,
    allows_null: bool,
    variadic: bool,
}

/// What a type asks Serde for. It ends the reading as if it were an error.
#[derive(Debug)]
struct Asked {
    kind: &'static str,
    allows_null: bool,
}

const ANY: Asked = Asked {
    kind: "mixed",
    allows_null: true,
};

impl std::fmt::Display for Asked {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.kind)
    }
}

impl std::error::Error for Asked {}

impl de::Error for Asked {
    fn custom<T: std::fmt::Display>(_: T) -> Self {
        ANY
    }
}

struct Probe;

macro_rules! kinds {
    ($($kind:literal: $($method:ident)*;)*) => {$($(
        fn $method<V: de::Visitor<'de>>(self, _: V) -> std::result::Result<V::Value, Asked> {
            Err(Asked { kind: $kind, allows_null: $kind == "null" })
        }
    )*)*};
}

impl<'de> Deserializer<'de> for Probe {
    type Error = Asked;

    kinds! {
        "bool": deserialize_bool;
        "int": deserialize_i8 deserialize_i16 deserialize_i32 deserialize_i64
            deserialize_u8 deserialize_u16 deserialize_u32 deserialize_u64;
        "float": deserialize_f32 deserialize_f64;
        "string": deserialize_char deserialize_str deserialize_string;
        "null": deserialize_unit;
        // The Server takes a list or a map for it.
        "array": deserialize_seq deserialize_map;
    }

    fn deserialize_any<V: de::Visitor<'de>>(self, _: V) -> std::result::Result<V::Value, Asked> {
        Err(ANY)
    }

    fn deserialize_unit_struct<V: de::Visitor<'de>>(
        self,
        _: &'static str,
        visitor: V,
    ) -> std::result::Result<V::Value, Asked> {
        self.deserialize_unit(visitor)
    }

    fn deserialize_tuple<V: de::Visitor<'de>>(
        self,
        _: usize,
        visitor: V,
    ) -> std::result::Result<V::Value, Asked> {
        self.deserialize_seq(visitor)
    }

    fn deserialize_tuple_struct<V: de::Visitor<'de>>(
        self,
        _: &'static str,
        _: usize,
        visitor: V,
    ) -> std::result::Result<V::Value, Asked> {
        self.deserialize_seq(visitor)
    }

    fn deserialize_struct<V: de::Visitor<'de>>(
        self,
        _: &'static str,
        _: &'static [&'static str],
        visitor: V,
    ) -> std::result::Result<V::Value, Asked> {
        self.deserialize_map(visitor)
    }

    fn deserialize_option<V: de::Visitor<'de>>(
        self,
        visitor: V,
    ) -> std::result::Result<V::Value, Asked> {
        visitor.visit_some(self).map_err(|asked| Asked {
            allows_null: true,
            ..asked
        })
    }

    fn deserialize_newtype_struct<V: de::Visitor<'de>>(
        self,
        _: &'static str,
        visitor: V,
    ) -> std::result::Result<V::Value, Asked> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_enum<V: de::Visitor<'de>>(
        self,
        _: &'static str,
        _: &'static [&'static str],
        visitor: V,
    ) -> std::result::Result<V::Value, Asked> {
        // A name or a map.
        self.deserialize_any(visitor)
    }

    forward_to_deserialize_any! { i128 u128 bytes byte_buf identifier ignored_any }
}

fn parameter<T: DeserializeOwned>(variadic: bool) -> Parameter {
    let asked = T::deserialize(Probe).err().unwrap_or(ANY);
    Parameter {
        kind: asked.kind,
        allows_null: asked.allows_null,
        variadic,
    }
}

fn binds<T: DeserializeOwned>(arguments: Vec<AvroValue>) -> bool {
    AvroValue::Array(arguments).deserialize::<T>().is_ok()
}

impl<T: DeserializeOwned> sealed::Parameters for Vec<T> {
    fn parameters() -> Vec<Parameter> {
        vec![parameter::<T>(true)]
    }

    fn bind(arguments: Vec<AvroValue>) -> bool {
        binds::<Self>(arguments)
    }
}

impl sealed::Parameters for () {
    fn parameters() -> Vec<Parameter> {
        Vec::new()
    }

    fn bind(arguments: Vec<AvroValue>) -> bool {
        arguments.is_empty()
    }
}

macro_rules! tuples {
    ($($member:ident)*) => {
        impl<$($member: DeserializeOwned),*> sealed::Parameters for ($($member,)*) {
            fn parameters() -> Vec<Parameter> {
                vec![$(parameter::<$member>(false)),*]
            }

            fn bind(arguments: Vec<AvroValue>) -> bool {
                binds::<Self>(arguments)
            }
        }
    };
}
tuples!(A);
tuples!(A B);
tuples!(A B C);
tuples!(A B C D);
tuples!(A B C D E);
tuples!(A B C D E F);
tuples!(A B C D E F G);
tuples!(A B C D E F G H);

impl Parameter {
    /// As the Server's `matches_type`.
    fn takes(&self, value: &AvroValue) -> bool {
        use AvroValue::*;
        match (self.kind, value) {
            (_, Null) => self.allows_null,
            ("bool", value) => matches!(value, Boolean(_)),
            ("int", value) => matches!(value, Long(_)),
            ("float", value) => matches!(value, Long(_) | Double(_)),
            ("string", value) => matches!(value, String(_)),
            ("array", value) => matches!(value, Array(_) | Map(_)),
            ("null", _) => false,
            _ => true,
        }
    }

    fn contract(&self, position: usize) -> Value {
        json!({
            "name": if self.variadic { "args".to_owned() } else { format!("arg{position}") },
            "position": position,
            "required": !self.variadic,
            "variadic": self.variadic,
            "type": (self.kind != "mixed").then_some(self.kind),
            "allows_null": self.allows_null,
            "default_available": false,
            "default": null,
        })
    }
}

impl SignalDeclaration {
    pub(super) fn new<T: SignalTypes>() -> Self {
        Self {
            parameters: T::parameters(),
            bind: T::bind,
        }
    }

    pub(super) fn contract(&self, name: &str) -> Value {
        let parameters = self.parameters.iter().enumerate();
        let parameters: Vec<_> = parameters
            .map(|(position, parameter)| parameter.contract(position))
            .collect();
        json!({"name": name, "parameters": parameters})
    }

    /// Whether the Server takes these arguments when a signal is sent.
    pub(super) fn server_takes(&self, arguments: &[AvroValue]) -> bool {
        match self.parameters.as_slice() {
            [all] if all.variadic => arguments.iter().all(|value| all.takes(value)),
            each => {
                each.len() == arguments.len()
                    && each
                        .iter()
                        .zip(arguments)
                        .all(|(parameter, value)| parameter.takes(value))
            }
        }
    }

    /// Whether the workflow can read these arguments as it declared them.
    pub(super) fn takes(&self, arguments: Vec<AvroValue>) -> bool {
        self.server_takes(&arguments) && (self.bind)(arguments)
    }
}
