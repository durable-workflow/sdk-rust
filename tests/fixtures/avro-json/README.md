# Avro JSON Value vectors

`avro-json-value-v1.json` is copied byte for byte from
[`durable-workflow/server` at `dadc8e016634b5acc52d6dfe80f44b8ab234a5e8`](https://github.com/durable-workflow/server/blob/dadc8e016634b5acc52d6dfe80f44b8ab234a5e8/tests/Fixtures/Codec/avro-json-value-v1.json).
It has SHA-256
`4e92cd40b63e946b6761ea5ca8fc85257ebe92df7af665e1e52f803b1e7e606f`.

`avro-json-value-v2.json` is copied byte for byte from
[`durable-workflow/server` at `e40083a24c2a14d204fa54ec99d879b805beec06`](https://github.com/durable-workflow/server/blob/e40083a24c2a14d204fa54ec99d879b805beec06/tests/Fixtures/Codec/avro-json-value-v2.json).
It has SHA-256
`974c20d169f5c5927df2ef8f7da0d8cb62e35c403a589b6d3329d467e5361626`.
Version 2 keeps each map's member order
([server#1794](https://github.com/durable-workflow/server/issues/1794)):
`nested-map-reversed` pins member-order bytes, and `map-member-order-kept`
and `map-sorted-members` are new.

Server issue [#1598](https://github.com/durable-workflow/server/issues/1598)
tracks the format.

`src/avro_json/tests.rs` pins each file by its hash. Each of the 28 valid v2
vectors reads as exactly its binary frame, with map entries in JSON member
order. A frame whose maps are in UTF-8 key order, the SDK's canonical form,
also writes Avro JSON that reads back as the same frame. The SDK writes no
other frame as Avro JSON: `map-member-order-kept` and `nested-map-reversed`
stay binary, and their Avro JSON reads as the same value. Each of the 40
invalid vectors in either file is refused with the Server's error name.

Every v1 vector still reads as the same value. All but v1's
`nested-map-reversed` read as exactly their v1 frame. That vector's v1 frame
is sorted, and its members are reversed, so it reads as the member-order
frame that v2 pins.
