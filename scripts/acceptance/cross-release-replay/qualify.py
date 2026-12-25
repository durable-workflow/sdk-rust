#!/usr/bin/env python3
"""Run the credential-free cross-release gate on the approved core crate."""

import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import tomllib
from urllib.request import urlopen

HERE = Path(__file__).resolve().parent
PACKAGE = "durable-workflow"
REGISTRY = "crates.io"
INDEX = "https://index.crates.io/du/ra/durable-workflow"
REGISTRY_SOURCE = "registry+https://github.com/rust-lang/crates.io-index"
SERVER_IMAGE = "ghcr.io/durable-workflow/server@"
# The Server that this SDK release needs, and the one that the release before
# ran with. After a release, set the previous one to the current one.
SERVER = ("3.79.0", "sha256:42393ce6e002282a0b77a548f76b19d808958965d630a72533511bfd454f419f")
PREVIOUS_SERVER = ("3.79.0", "sha256:42393ce6e002282a0b77a548f76b19d808958965d630a72533511bfd454f419f")
# Raise it when the workflow of a shared case changes.
FIXTURE_VERSION = 2
STABLE = re.compile(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)")
RELEASE = re.compile(STABLE.pattern + r"(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?(?:\+[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?")


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def artifact(version, checksum):
    return {"registry": REGISTRY, "package": PACKAGE, "version": version, "artifact_sha256": checksum}


def stable_version(raw):
    match = STABLE.fullmatch(raw)
    return tuple(map(int, match.groups())) if match else None


def registry_predecessor(candidate, rows):
    available = [
        (version, row)
        for row in rows
        if row.get("name") == PACKAGE and row.get("yanked") is False
        and (version := stable_version(row["vers"])) and version < candidate
    ]
    if not available:
        raise RuntimeError("no eligible published predecessor for the Rust core crate")
    _, prior = max(available, key=lambda entry: entry[0])
    if not re.fullmatch("[a-f0-9]{64}", prior["cksum"]):
        raise RuntimeError("crates.io predecessor has no valid archive SHA-256")
    return artifact(prior["vers"], prior["cksum"])


def unpack_candidate(archive_path, candidate, revision, directory):
    if digest(archive_path) != candidate["artifact_sha256"]:
        raise RuntimeError("candidate archive differs from the approved package")
    root = f"{PACKAGE}-{candidate['version']}"
    with tarfile.open(archive_path, mode="r:gz") as archive:
        members = archive.getmembers()
        if not members or any(
            entry.name.split("/", 1)[0] != root or not (entry.isfile() or entry.isdir())
            for entry in members
        ):
            raise RuntimeError("candidate archive does not have the expected crate layout")
        archive.extractall(directory, members, filter="data")
    package = directory / root
    identity = tomllib.loads((package / "Cargo.toml").read_text())["package"]
    vcs = json.loads((package / ".cargo_vcs_info.json").read_text())["git"]
    if (
        identity["name"] != PACKAGE or identity["version"] != candidate["version"]
        or vcs["sha1"] != revision or vcs.get("dirty", False)
    ):
        raise RuntimeError("candidate identity differs from the approved package")
    return package


def build(directory, package, path=None):
    (directory / "src").mkdir(parents=True)
    shutil.copyfile(HERE / "fixture" / "src" / "main.rs", directory / "src" / "main.rs")
    version = json.dumps("=" + package["version"])
    dependency = f"{{ version = {version}, path = {json.dumps(str(path))} }}" if path else version
    template = (HERE / "fixture" / "Cargo.toml.in").read_text()
    (directory / "Cargo.toml").write_text(template.replace("@SDK_DEPENDENCY@", dependency))
    target = directory.parent / "target"
    env = {**os.environ, "CARGO_TARGET_DIR": str(target)}
    subprocess.run(["cargo", "generate-lockfile"], cwd=directory, env=env, check=True, timeout=120)
    packages = tomllib.loads((directory / "Cargo.lock").read_text())["package"]
    crates = [crate for crate in packages if crate["name"] == PACKAGE]
    if len(crates) != 1 or crates[0]["version"] != package["version"]:
        raise RuntimeError("consumer lockfile did not select the exact SDK version")
    crate = crates[0]
    if path is None and (crate.get("source"), crate.get("checksum")) != (
        REGISTRY_SOURCE, package["artifact_sha256"],
    ):
        raise RuntimeError("registry consumer lockfile differs from the approved archive")
    if path is not None and "source" in crate:
        raise RuntimeError("candidate consumer did not use the approved local archive")
    subprocess.run(["cargo", "build", "--locked", "--jobs", "2"], cwd=directory, env=env, check=True, timeout=600)
    binary = directory / "replay-worker"
    shutil.copyfile(target / "debug" / "cross-release-replay", binary)
    binary.chmod(0o700)
    return binary


def retain_capture(capture, output, contract, package, revision, predecessor):
    policy = json.loads(contract.read_text())
    output.mkdir(parents=True)
    cases = {}
    for family in policy["families"]:
        name = f"{family}.json"
        shutil.copyfile(capture / name, output / name)
        decisions = json.loads((capture / f"{family}.decisions.json").read_text())
        cases[family] = {
            "golden_family": policy["golden_family"][family],
            "variant": "default",
            "sha256": digest(output / name),
            **decisions,
        }
    control = "reorder-after-restart"
    name = f"controls/{control}.json"
    (output / "controls").mkdir()
    shutil.copyfile(capture / name, output / name)
    write_json(output / "manifest.json", {
        "schema": "durable-workflow.cross-release-replay-set.v1",
        "sdk": "rust",
        "package_key": PACKAGE,
        "artifact": package,
        "source_revision": revision,
        "predecessor": predecessor,
        "runtime": {"kind": "native", "backend": "sqlite", "version": SERVER[0], "image_index": SERVER[1]},
        "fixture_version": FIXTURE_VERSION,
        "cases": cases,
        "controls": {control: {
            "sha256": digest(output / name),
            "expected": json.loads((capture / f"{control}.expected.json").read_text()),
        }},
    })


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--corpus", type=Path, required=True)
    parser.add_argument("--version", required=True)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--checksum", required=True)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    version = RELEASE.fullmatch(args.version)
    if not (version and re.fullmatch("[a-f0-9]{40}", args.revision) and re.fullmatch("[a-f0-9]{64}", args.checksum)):
        parser.error("expected an exact SDK version, source revision and approved archive SHA-256")
    if not subprocess.check_output(["rustc", "--version"], text=True).startswith("rustc 1.89.0 "):
        raise RuntimeError("cross-release consumer builds require Rust 1.89.0")
    corpus = args.corpus.resolve()
    contract = corpus / "manifest.json"
    output = args.out.resolve()
    candidate = artifact(args.version, args.checksum)
    with urlopen(INDEX, timeout=20) as index:
        predecessor = registry_predecessor(tuple(map(int, version.groups())), map(json.loads, index))
    retained = corpus / "sets" / "rust" / PACKAGE / predecessor["version"] / "sqlite"
    retained_manifest = json.loads((retained / "manifest.json").read_text())
    if retained_manifest["artifact"] != predecessor or retained_manifest.get("fixture_version") != FIXTURE_VERSION:
        raise RuntimeError("the recorded set belongs to another package or another version of the fixture")
    # Another image is for a trial with a Server that isn't published.
    trial = os.environ.get("DW_REPLAY_SERVER_IMAGE")
    with tempfile.TemporaryDirectory(prefix="sdk-rust-release-pair-") as temporary:
        stage = Path(temporary)
        path = unpack_candidate(args.archive, candidate, args.revision, stage)
        older = build(stage / "predecessor", predecessor)
        newer = build(stage / "candidate", candidate, path)
        capture = stage / "capture"
        subprocess.run([
            sys.executable, str(HERE / "run.py"),
            "--previous-image", SERVER_IMAGE + PREVIOUS_SERVER[1], "--image", trial or SERVER_IMAGE + SERVER[1],
            "--predecessor", str(older), "--candidate", str(newer),
            "--contract", str(contract), "--retained", str(retained), "--out", str(capture),
        ], check=True, timeout=300)
        for part in ("upgraded", "current"):
            receipts = output / "receipts" / part
            receipts.mkdir(parents=True)
            for file in (capture / part).glob("*.receipt.json"):
                shutil.copyfile(file, receipts / file.name)
        if not trial:
            retain_capture(capture / "current", output / "set", contract, candidate, args.revision, predecessor)
        write_json(output / "identity.json", {
            "candidate": candidate, "candidate_revision": args.revision,
            "predecessor": predecessor, "predecessor_revision": retained_manifest["source_revision"],
            "servers": [PREVIOUS_SERVER[0], trial or SERVER[0]],
            "retained_manifest_sha256": digest(retained / "manifest.json"),
        })


if __name__ == "__main__":
    main()
