# Rust cross-release replay

The release gate builds the approved `durable-workflow` archive and its
closest lower non-yanked stable crates.io version as separate Rust 1.86
consumers. It checks the predecessor's registry checksum against the retained
set in the [shared corpus](https://github.com/durable-workflow/.github/tree/main/conformance/cross-release-replay)
before building either worker. Each Cargo build uses two jobs.

Each direction replays the opposite worker's history offline and restarts a
live run with the opposite worker after the producer commits a signal wait.
Both producers' complete decision records must match the retained predecessor
when qualifying its fixture version.
The driver compares the original history prefix, the activity input observed
during offline replay and the terminal Avro result. The ordered activity
control delivers the second result at the first recorded position in the
offline test history. The replacement application's fixture observes that
same recorded value at its
first activity-result boundary. The isolated Native run retains the genuine
history and the SDK reports the same command mismatch as offline replay.

To qualify a crate locally, use Linux with Docker, Python 3.12 or later and
Rust 1.86.0. Provide the exact archive that passed the ordinary release gate.
For the historical 5.4.0/5.5.0 pair, use the published 5.5.0 archive as the
candidate.

```sh
python3 scripts/acceptance/cross-release-replay/qualify.py \
  --corpus "$CORPUS_CHECKOUT/conformance/cross-release-replay" \
  --version "$RELEASE_TAG" --revision "$RELEASE_COMMIT" \
  --checksum "$CRATE_SHA256" --archive "$APPROVED_CRATE" \
  --fixture-version 2 --out "$REPLAY_EVIDENCE"
```

When the retained predecessor uses version 1 and the release selects version
2, both exact crates first qualify against the retained histories on Native
3.35.0, then qualify against each other's histories and decisions on Native
3.35.1. The version 2 update completes the condition wait before any signal.
The release evidence includes receipts for both comparisons and a version 2
candidate set. Future releases with a version 2 predecessor qualify against
its retained version 2 histories.

The runner uses pinned Native images, a loopback endpoint, a synthetic
credential and a disposable SQLite store. The output includes the package
identities, the candidate set and the original-run receipts for both worker
directions. Each reorder receipt records the four portable fields separately
for offline replay and the live replacement. The Cross-release replay CI
workflow uploads those receipts for the reference 5.4.0/5.5.0 pair.

After publication, confirm the registry archive checksum against
`identity.json`, then submit `set/` to the shared corpus under
`sets/rust/durable-workflow/<registry-version>/sqlite/`. Once that change
merges, advance the corpus commit in the release workflow so the next
release can find its required predecessor. The Laravel integration has its
own registry identity, so its package history belongs under a separate key.
