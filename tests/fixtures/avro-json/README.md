# Avro JSON Value vectors

`avro-json-value-v1.json` is copied byte for byte from
[`durable-workflow/server` at `dadc8e016634b5acc52d6dfe80f44b8ab234a5e8`](https://github.com/durable-workflow/server/blob/dadc8e016634b5acc52d6dfe80f44b8ab234a5e8/tests/Fixtures/Codec/avro-json-value-v1.json).
It has SHA-256
`4e92cd40b63e946b6761ea5ca8fc85257ebe92df7af665e1e52f803b1e7e606f`.
Server issue [#1598](https://github.com/durable-workflow/server/issues/1598)
tracks the format.

`src/avro_json/tests.rs` pins the file by that hash. Every one of the 26 valid
vectors converts both ways: its Avro JSON reads as exactly its binary frame,
and its binary frame writes Avro JSON that reads back as the same frame. Each
of the 40 invalid vectors is refused with the Server's error name.
