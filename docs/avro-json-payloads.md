# Avro JSON payloads: design notes

These notes record how the Rust SDK implements the optional Avro JSON payload
format (durable-workflow/server#1598) and why. The user-facing description is
the README section *Avro JSON payloads*. The Server contracts are
`docs/contracts/avro-json-*.md` in durable-workflow/server.

## One boundary

Every typed request goes through `Client::send_json_with_timeout`. That is the
only place that converts, resends or normalizes:

1. The body is built as before, including the lease credential, failure-report
   budgets and payload storage. Then the Avro JSON registration token is added
   where it applies.
2. `avro_json/transport.rs` maps the method and path to a discovery member and
   its payload slots. If the member is advertised and no Server refused it
   since the last discovery read, each slot holding an exact inline
   `{"codec":"avro","blob":…}` envelope is converted.
3. The converted body is sent only if it fits the route's byte budget (or is
   no larger than the binary body) and reads back as JSON. The binary body is
   kept for one resend.
4. A `422` whose reason is `unsupported_payload_codec`, or `validation_failed`
   with a message or error that starts with `unsupported_payload_codec`, swaps
   in the binary body and sends again under the same key or lease. The member
   is then binary until the next discovery read.
5. A successful answer is normalized before it is decoded: every
   `{"codec":"avro-json","value":…}` object becomes the binary envelope at
   the same position, with each map's entries in JSON member order, and the
   rest of the bytes are untouched.
   An invalid one is `Error::Codec("invalid_avro_json_payload: …")`.

`RawRequest` uses its own path and is never rewritten. External payload
downloads and uploads carry no envelopes.

Discovery is the `GET /api/cluster/info` answer. Any such answer the client
reads, including the payload-policy read in `runtime_uploads.rs`, refreshes
it, and the transport reads it itself only when the copy is older than one
minute. A failed read advertises nothing until the next read.

## Codec

`avro_json.rs` converts between the single-object binary frame and the Avro
JSON datum of the fixed Value schema. It checks the Server's v1 and v2
vectors (`tests/fixtures/avro-json/`, each pinned by SHA-256): all 28 valid
v2 vectors read as exactly their binary frame, the 26 whose maps are sorted
also convert back, and the 40 invalid ones of each file are refused with the
Server's error names.

- Binary to JSON decodes with the SDK's own codec and converts only if
  re-encoding gives back the same bytes. A non-canonical frame, a protected
  frame or a non-Value blob stays binary, so a conversion can never change
  stored bytes.
- Longs are exact `i64`. Doubles must be finite and keep `-0.0`. Bytes are
  code points U+0000 to U+00FF. Union branches must be fully qualified.
  Duplicate map keys are refused. Depth is bounded at 64 Values and the count
  at 16,384, as on the Server.
- JSON to binary keeps each map's member order at every depth
  (server#1794). The reader builds the encoder's ordered-map datum directly
  instead of an `AvroValue::Map`, which is a `BTreeMap` and would sort it.
  Since Native 3.57.0 the Server stores Avro JSON input in member order and
  projects every map in stored order, so the normalized frame equals the
  stored frame byte for byte.
- Answers are read with a small strict JSON reader that keeps byte spans and
  its own stack, so a deep Avro JSON answer cannot exceed `serde_json`'s
  nesting limit or the thread stack before it is normalized.

`avro_json_numbers.rs` is unrelated: it keeps numeric identity for plain JSON
values the SDK reads, and is unchanged.

## Registration

`Worker::register` lists `avro_json_workflow_task_responses_v2` when the
client opted in, has no payload protection, the worker has workflow types and
`worker_protocol.server_capabilities` advertises that descriptor with
`version: 2`, or else `avro_json_workflow_task_responses_v1` when that one is
advertised with `version: 1`. It lists `avro_json_activity_arguments_v2` or
`_v1` on the same terms for activity types, and only when provisional
delivery (`activity_delivery_release_v1`) is advertised too. Each projection
is listed once. The registration token is kept per worker ID only if the
reply is registered for that worker, carries a well-formed token and confirms
the listed flag at its version (and, for activity arguments, provisional
delivery). Deregistration forgets it.

Version 2 (server#1794) promises maps in stored order both ways. Falling back
to version 1 on a Server that advertises only version 1 (Native up to 3.56.0)
is safe for this SDK, unlike for SDKs whose maps keep insertion order. Such a
Server sorts the maps of Avro JSON input, but this SDK sends Avro JSON only
for canonical frames, whose maps are already sorted, so the stored bytes are
the same. Its projection already wrote maps in stored order, which the
normalizer keeps. And the SDK reads every map as a `BTreeMap`, so no order
reaches workflow code.

## Replay audit

Normalization happens before any SDK code reads an answer, so recorded
history, the sticky cache and replay only ever hold binary envelopes. The
SDK's own encoder writes canonical frames: maps are `BTreeMap`s, so keys are
in UTF-8 byte order, and only such frames are sent as Avro JSON. Every
Server stores them with the same bytes. A map stored in another order, by
another SDK's binary worker or by a Server from 3.57.0 on, is projected in
that order and normalized back to the stored frame. A payload therefore has
the same bytes whichever format carried it.

Places that compare payloads:

- `external_signal.rs` and `nexus.rs` compare decoded `AvroValue`s through
  `avro_json_numbers::matches_recorded`;
- query-signal deduplication and memo upserts compare decoded values;
- `tracked_history.rs`, `cancellation_scope_history.rs`, `update_replay.rs`
  and the sticky cache compare IDs, sequences and JSON metadata, not payload
  bytes;
- the replay regression corpus decodes payloads before comparing them.

No comparison of raw payload bytes across formats was found, and none of
these files changed.

The PHP and Python SDKs keep `record_side_effect`, `record_local_activity`
and the continuation result binary because their maps keep insertion order,
which a Server up to Native 3.56.0 sorted on Avro JSON input, so a conversion
could change recorded bytes. The Rust encoder is canonical, and conversion is
refused unless re-encoding reproduces the original bytes. A sorted map is
stored with the same bytes by a Server that sorts and by one that keeps
member order, so Rust converts these members as the Go SDK does, on every
Server version.

Workflow code gets a side effect's own value on the first run and the decoded
stored value on replay. That holds in binary mode too, and the stored bytes
are the same in both modes, so Avro JSON adds no difference between the first
run and replay. `values_read_back_on_replay_are_stored_byte_for_byte` in
`src/avro_json/tests.rs` pins this for side effects, local activities,
workflow results and continuation results.

## Not covered

- Strict JSON-only workers (`avro_json_strict_v1`) are not exposed.
- The SDK never sends `accept_history_encoding`, so it never receives
  compressed history.
- Heartbeat details are plain JSON in this SDK, so the heartbeat route has
  nothing to convert.
- Payload protection turns the option off.
