use super::*;
use crate::signal_types::SignalDeclaration;
use serde::Deserialize;

#[derive(Deserialize)]
#[allow(dead_code)]
struct Order {
    id: i64,
}

#[derive(Deserialize)]
#[allow(dead_code)]
struct Amount(f64);

#[derive(Deserialize)]
#[allow(dead_code)]
enum Decision {
    Approved,
    Refused(String),
}

type Everything = (
    u8,
    Amount,
    Option<String>,
    bool,
    Vec<u8>,
    Order,
    Decision,
    Value,
);

#[test]
fn the_contract_comes_from_what_each_type_reads() {
    let declared = SignalDeclaration::new::<Everything>().contract("go");
    let seen: Vec<_> = declared["parameters"]
        .as_array()
        .unwrap()
        .iter()
        .map(|parameter| json!([parameter["type"], parameter["allows_null"]]))
        .collect();
    let wanted = json!([
        ["int", false],
        ["float", false],
        ["string", true],
        ["bool", false],
        ["array", false],
        ["array", false],
        [null, true],
        [null, true]
    ]);
    assert_eq!(json!(seen), wanted);
    assert_eq!(
        declared["parameters"][2],
        json!({"name": "arg2", "position": 2, "required": true, "variadic": false, "type": "string",
            "allows_null": true, "default_available": false, "default": null})
    );
    assert_eq!(
        SignalDeclaration::new::<()>().contract("go")["parameters"],
        json!([])
    );
}

#[test]
fn a_type_with_checks_of_its_own_is_still_declared() {
    let declared = SignalDeclaration::new::<(Uuid, i64)>().contract("go");
    assert_eq!(declared["parameters"][0]["type"], "string");
    assert_eq!(declared["parameters"][1]["type"], "int");
}

/// The Server refuses no signal that the workflow can read.
#[test]
fn the_server_takes_what_binds() {
    fn check<T: SignalTypes + DeserializeOwned>() {
        let declared = SignalDeclaration::new::<T>();
        let empty = Default::default;
        let values = [
            AvroValue::Null,
            AvroValue::Boolean(true),
            AvroValue::Long(1),
            AvroValue::Double(1.5),
            AvroValue::Bytes(vec![1]),
            AvroValue::String("Approved".into()),
            AvroValue::Array(vec![AvroValue::Long(1)]),
            AvroValue::Array(empty()),
            AvroValue::Map([("id".to_owned(), AvroValue::Long(1))].into()),
            AvroValue::Map([("Refused".to_owned(), AvroValue::String("no".into()))].into()),
        ];
        for value in values {
            let arguments = vec![value];
            if AvroValue::Array(arguments.clone())
                .deserialize::<T>()
                .is_ok()
            {
                assert!(
                    declared.server_takes(&arguments),
                    "{declared:?} {arguments:?}"
                );
            }
        }
    }
    check::<(u8,)>();
    check::<(i64,)>();
    check::<(f32,)>();
    check::<(Amount,)>();
    check::<(Option<bool>,)>();
    check::<(Vec<u8>,)>();
    check::<(HashMap<String, i64>,)>();
    check::<(Order,)>();
    check::<(Option<Order>,)>();
    check::<(Decision,)>();
    check::<((),)>();
    check::<(Value,)>();
    check::<Vec<Value>>();
    check::<Vec<i64>>();
}

#[test]
fn arguments_that_cannot_be_read_as_declared_do_not_fit() {
    fn takes<T: SignalTypes>(arguments: Value) -> bool {
        let AvroValue::Array(arguments) = AvroValue::from_serialize(&arguments).unwrap() else {
            unreachable!()
        };
        SignalDeclaration::new::<T>().takes(arguments)
    }
    assert!(takes::<(i64, String)>(json!([1, "a"])));
    for wrong in [
        json!([1]),
        json!([1, "a", "a"]),
        json!(["a", 1]),
        json!([1, null]),
    ] {
        assert!(!takes::<(i64, String)>(wrong.clone()), "{wrong}");
    }
    assert!(takes::<Vec<i64>>(json!([1, 2])));
    assert!(!takes::<Vec<i64>>(json!([1, "a"])));
    assert!(takes::<()>(json!([])));
    assert!(!takes::<()>(json!([1])));
    // The Server doesn't know these types, so the worker decides.
    assert!(takes::<(Order,)>(json!([{"id": 1}])));
    assert!(!takes::<(Order,)>(json!([{"id": "one"}])));
    assert!(!takes::<(Decision,)>(json!(["Postponed"])));
    assert!(!takes::<(Uuid,)>(json!(["not one"])));
}
