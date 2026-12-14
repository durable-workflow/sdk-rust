"""The lifecycle job's published crate tracks the newest release.

Like the replay corpus pin in release.yml, the published crate in
check-drain.sh moves after each release. Until the next release is prepared
it may name the newest approved release or the one before it. A release prep
(a new Cargo.toml version) that leaves it behind the newest earlier approved
release fails here.
"""

import json
from pathlib import Path
import re
import tomllib
import unittest

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
APPROVED = ROOT / "release" / "approved-packages"


def version(text):
    if not re.fullmatch(r"\d+\.\d+\.\d+", text):
        raise AssertionError(f"not a release version: {text}")
    return tuple(int(part) for part in text.split("."))


def pinned():
    script = (HERE / "check-drain.sh").read_text()
    release = re.search(r"^release_version=(\S+)$", script, re.MULTILINE)
    checksum = re.search(r"^release_checksum=([0-9a-f]{64})$", script, re.MULTILINE)
    if release is None or checksum is None:
        raise AssertionError("check-drain.sh must pin release_version and release_checksum")
    return release.group(1), checksum.group(1)


class ReleasePinTest(unittest.TestCase):
    def test_the_published_crate_is_an_approved_release(self):
        release, checksum = pinned()
        approval = json.loads((APPROVED / f"{release}.json").read_text())
        self.assertEqual(approval["version"], release)
        self.assertEqual(approval["crate_sha256"], checksum)

    def test_the_published_crate_tracks_the_newest_release(self):
        current = version(tomllib.loads((ROOT / "Cargo.toml").read_text())["package"]["version"])
        approved = sorted(version(path.stem) for path in APPROVED.glob("*.json")
                          if not path.name.endswith(".summary.json"))
        earlier = [release for release in approved if release < current]
        allowed = {earlier[-1]} | ({current} if current in approved else set())
        self.assertIn(version(pinned()[0]), allowed,
                      "move the published lifecycle crate in check-drain.sh to the newest release")

    def test_the_workflow_retains_the_published_receipt(self):
        workflow = (ROOT / ".github" / "workflows" / "worker-lifecycle.yml").read_text()
        self.assertIn(f"worker-lifecycle/{pinned()[0]}.json", workflow)


if __name__ == "__main__":
    unittest.main()
