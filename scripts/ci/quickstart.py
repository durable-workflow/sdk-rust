#!/usr/bin/env python3
"""Follow the first workflow in README.md literally, as a new user does.

The script takes the section's code blocks in order: it runs the shell blocks in
one Bash session in an empty directory and saves the program under the name that
the text gives it. The last shell block starts the program; it runs twice, and
the last line of its output must be the result that README.md shows.

    quickstart.py             with the published package
    quickstart.py --checkout  with the SDK of this checkout in its place

It needs Docker and the SDK's language, and it uses port 8080.
"""
import argparse
import pathlib
import re
import shlex
import subprocess
import sys
import tempfile
import time

ROOT = pathlib.Path(__file__).resolve().parents[2]
SECTION = "## Run your first workflow"
LANGUAGE, PROGRAM = "rust", "src/main.rs"
EXAMPLE = ROOT / "examples/first_workflow.rs"


USE_CHECKOUT = f"cargo add durable-workflow --path {shlex.quote(str(ROOT))}\n"


def main():
    options = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    options.add_argument("--checkout", action="store_true")
    checkout = options.parse_args().checkout

    section = (ROOT / "README.md").read_text().split(SECTION + "\n", 1)[1].split("\n## ", 1)[0]
    blocks = re.findall(r"^```(\w+)[^\n]*\n(.*?)^```$", section, re.M | re.S)
    shell = [text for language, text in blocks if language == "sh"]
    (program,) = (text for language, text in blocks if language == LANGUAGE)
    (expected,) = (text.strip() for language, text in blocks if language == "text")
    if program != EXAMPLE.read_text():
        sys.exit(f"README.md's program and {EXAMPLE.relative_to(ROOT)} differ")

    with tempfile.TemporaryDirectory() as home:
        saved = pathlib.Path(home, ".program")
        saved.write_text(program)
        steps = ["set -euxo pipefail\n"]
        for language, text in blocks:
            if language == "sh" and text is not shell[-1]:
                steps.append(text)
            elif language == LANGUAGE:
                steps.append(f"cp {shlex.quote(str(saved))} {PROGRAM}\n")
                if checkout:
                    steps.append(USE_CHECKOUT)
        for number in (1, 2):
            steps.append(f"{{\n{shell[-1]}}} | tee {shlex.quote(home)}/output{number}\n")
        started = time.monotonic()
        try:
            subprocess.run(["bash", "-c", "".join(steps)], cwd=home, check=True, timeout=900)
        except subprocess.CalledProcessError as error:
            subprocess.run(["docker", "logs", "--tail", "50", "durable-workflow-server"], check=False)
            sys.exit(f"README.md's first workflow failed with exit code {error.returncode}")
        finally:
            subprocess.run(["docker", "rm", "-f", "durable-workflow-server"], check=False, capture_output=True)
        for number in (1, 2):
            lines = pathlib.Path(home, f"output{number}").read_text().strip().splitlines()
            if not lines or lines[-1] != expected:
                sys.exit(f"run {number} ended with {lines[-1:]}, but README.md shows {expected!r}")
        print(f"Both runs ended with {expected!r}, {time.monotonic() - started:.0f} s after the first command")


if __name__ == "__main__":
    main()
