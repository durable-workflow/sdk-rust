# Rust cross-release replay

A running workflow has to survive the step from one SDK release to the next.
The release gate takes that step with real runs before the crate is published.

1. A worker built with the previous release runs on the Server that it was
   published with. It leaves one run open for each case in
   `fixture/src/main.rs`, after a recorded signal wait.
2. The Server is replaced by the one that the new release needs, with the same
   database.
3. A worker built with the new release ends every run. A second set of runs
   starts and ends with the new release.
4. The new release replays every history offline, and the set that the previous
   release recorded for the
   [shared corpus](https://github.com/durable-workflow/.github/tree/main/conformance/cross-release-replay).
   The commands have to be the same. Options aren't compared, because an open
   step keeps its recorded ones.

In one more run, the worker sees the second activity's result at the first
activity. The worker and the offline replay have to report the same mismatch.

`SERVER` and `PREVIOUS_SERVER` in `qualify.py` name the two Servers. After a
release, set the previous one to the current one. Raise `FIXTURE_VERSION` when
you change the workflow of a shared case.

## Run it

The "Cross-release replay" workflow runs for a pull request that changes the
version in `Cargo.toml`. To run it yourself, use Linux with Docker, Python 3.12
or later and Rust 1.89.0. The archive comes from `cargo package`.

```sh
python3 scripts/acceptance/cross-release-replay/qualify.py \
  --corpus "$CORPUS_CHECKOUT/conformance/cross-release-replay" \
  --version "$RELEASE_TAG" --revision "$RELEASE_COMMIT" \
  --checksum "$CRATE_SHA256" --archive "$CRATE" --out "$REPLAY_EVIDENCE"
```

`DW_REPLAY_SERVER_IMAGE` names another image for the new Server, to try one that
isn't published yet. Such a run writes no set.

## After the release

Compare the registry's checksum of the crate with `identity.json`. Add `set/` to
the shared corpus at `sets/rust/durable-workflow/<version>/sqlite/`, and remove
the set of the release before. Then set the corpus commit in `release.yml` and
`cross-release-replay.yml` to the merged one.
