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
NATIVE_PINS = {
    1: ("3.35.0", "sha256:c23dd7b7e288fab2c69d04e6e837998d3f4684e4140a02247d8db16aa5097ec0"),
    2: ("3.35.1", "sha256:3803f4807b3028b7d935a9155c0b1b516ada210affc09a416b2bb7f82df036b4"),
}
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


def native_runtime(fixture_version):
    version, index = NATIVE_PINS[fixture_version]
    return {"kind": "native", "backend": "sqlite", "version": version, "image_index": index}


def fixture_plan(retained_manifest, predecessor, target_version):
    retained_version = retained_manifest.get("fixture_version", 1)
    if type(retained_version) is not int or retained_version not in NATIVE_PINS:
        raise RuntimeError("retained predecessor fixture version is unsupported")
    if retained_manifest["artifact"] != predecessor or retained_manifest["runtime"] != native_runtime(retained_version):
        raise RuntimeError("retained predecessor identity differs from the registry or Native pin")
    if retained_version > target_version:
        raise RuntimeError("fixture version cannot move backward")
    return (retained_version, target_version) if retained_version != target_version else (target_version,)


def retain_capture(capture, output, contract, package, revision, predecessor, fixture_version):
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
        "runtime": native_runtime(fixture_version),
        **({"fixture_version": fixture_version} if fixture_version != 1 else {}),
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
    parser.add_argument("--fixture-version", type=int, choices=NATIVE_PINS, default=1)
    args = parser.parse_args()
    version = RELEASE.fullmatch(args.version)
    if not (version and re.fullmatch("[a-f0-9]{40}", args.revision) and re.fullmatch("[a-f0-9]{64}", args.checksum)):
        parser.error("expected an exact SDK version, source revision and approved archive SHA-256")
    if not subprocess.check_output(["rustc", "--version"], text=True).startswith("rustc 1.86.0 "):
        raise RuntimeError("cross-release consumer builds require Rust 1.86.0")
    corpus = args.corpus.resolve()
    contract = corpus / "manifest.json"
    output = args.out.resolve()
    candidate = artifact(args.version, args.checksum)
    with urlopen(INDEX, timeout=20) as index:
        predecessor = registry_predecessor(tuple(map(int, version.groups())), map(json.loads, index))
    retained = corpus / "sets" / "rust" / PACKAGE / predecessor["version"] / "sqlite"
    retained_manifest = json.loads((retained / "manifest.json").read_text())
    comparisons = fixture_plan(retained_manifest, predecessor, args.fixture_version)
    with tempfile.TemporaryDirectory(prefix="sdk-rust-release-pair-") as temporary:
        stage = Path(temporary)
        path = unpack_candidate(args.archive, candidate, args.revision, stage)
        older = build(stage / "predecessor", predecessor)
        newer = build(stage / "candidate", candidate, path)
        evidence = []
        for fixture_version in comparisons:
            runtime = native_runtime(fixture_version)
            capture = stage / f"capture-{fixture_version}"
            retained_args = ["--retained", str(retained)] if fixture_version == comparisons[0] else []
            subprocess.run([
                sys.executable, str(HERE / "run.py"),
                "--image", "ghcr.io/durable-workflow/server@" + runtime["image_index"],
                "--fixture-version", str(fixture_version),
                "--first", str(older), "--second", str(newer),
                "--contract", str(contract), "--out", str(capture), *retained_args,
            ], check=True, timeout=180)
            evidence.append({
                "fixture_version": fixture_version, "runtime": runtime,
                "used_retained_predecessor": bool(retained_args),
            })

        for comparison in evidence:
            fixture_version = comparison["fixture_version"]
            capture = stage / f"capture-{fixture_version}"
            receipt_root = "receipts" if fixture_version == args.fixture_version else "previous-fixture-receipts"
            for direction in ("first", "second"):
                receipts = output / receipt_root / direction
                receipts.mkdir(parents=True)
                for file in (capture / direction).glob("*.receipt.json"):
                    shutil.copyfile(file, receipts / file.name)
        retain_capture(
            stage / f"capture-{args.fixture_version}" / "second", output / "set", contract,
            candidate, args.revision, predecessor, args.fixture_version,
        )
        target_runtime = native_runtime(args.fixture_version)
        write_json(output / "identity.json", {
            "candidate": candidate, "candidate_revision": args.revision,
            "predecessor": predecessor, "predecessor_revision": retained_manifest["source_revision"],
            "native_version": target_runtime["version"], "native_index": target_runtime["image_index"],
            "retained_manifest_sha256": digest(retained / "manifest.json"),
            "comparisons": evidence,
        })


if __name__ == "__main__":
    main()
