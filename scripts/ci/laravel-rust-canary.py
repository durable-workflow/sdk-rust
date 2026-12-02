#!/usr/bin/env python3
"""Daily canary for the newest published Laravel for Rust release.

`integrations/laravel` pins `laravel-rust` exactly because its 0.1.x API can
change in any release. `.github/workflows/laravel-rust-canary.yml` runs this
script in three steps:

  resolve  reads the pin and the newest crates.io releases (no write access);
  bump     moves the exact pin and the lock to one version, without building;
  report   keeps one tracking issue and one bump branch current (needs
           `contents: write` and `issues: write`, and runs no crate code).

Actions in this repository cannot open pull requests, so `report` pushes the
bump branch and links its compare page from the tracking issue.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
MANIFEST = Path('integrations/laravel/Cargo.toml')
README = Path('integrations/laravel/README.md')
CI_WORKFLOW = Path('.github/workflows/ci.yml')
CRATE = 'laravel-rust'
WORKFLOW_CRATE = 'laravel-rust-workflow'
ISSUE_TITLE = 'Laravel for Rust canary: a newer laravel-rust is published'
BRANCH_PREFIX = 'automation/laravel-rust-'
STATE_MARKER = re.compile(r'<!-- laravel-rust-canary: (\S+) (\S+) -->')
# Strict SemVer 2.0.0. Versions name a branch and are written into files.
SEMVER = re.compile(
    r'(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)'
    r'(?:-((?:0|[1-9]\d*|\d*[A-Za-z-][0-9A-Za-z-]*)'
    r'(?:\.(?:0|[1-9]\d*|\d*[A-Za-z-][0-9A-Za-z-]*))*))?'
    r'(?:\+([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?'
)
PIN = re.compile(r'^(laravel = \{ package = "laravel-rust", version = "=)([^"]+)(".*)$', re.M)
RUST_RELEASE = re.compile(r'(0|[1-9]\d*)\.(0|[1-9]\d*)(\.(0|[1-9]\d*))?')
RUST_VERSION = re.compile(r'^(rust-version = ")([^"]+)(")$', re.M)
SERVER_IMAGE = re.compile(r'^\s+SERVER_IMAGE: (ghcr\.io/durable-workflow/server@sha256:[0-9a-f]{64})\s*$')
OUTCOMES = {'success', 'failure', 'cancelled', 'skipped'}


class CanaryError(Exception):
    pass


def version(value: str) -> str:
    if not SEMVER.fullmatch(value):
        raise CanaryError(f'not a SemVer version: {value!r}')
    return value


def numeric(value: str) -> tuple[int, ...]:
    parts = tuple(int(part) for part in value.split('.'))
    return parts + (0,) * (3 - len(parts))


def rust_release(value: str) -> str:
    if not RUST_RELEASE.fullmatch(value):
        raise CanaryError(f'not a Rust release: {value!r}')
    return value


def pinned_version(manifest: str) -> str:
    matches = PIN.findall(manifest)
    if len(matches) != 1:
        raise CanaryError(f'{MANIFEST} must declare exactly one exact laravel-rust pin')
    return version(matches[0][1])


def rewrite_manifest(manifest: str, target: str, rust_version: str | None) -> str:
    version(target)
    pinned_version(manifest)
    manifest = PIN.sub(lambda match: match.group(1) + target + match.group(3), manifest)
    if rust_version is not None:
        current = RUST_VERSION.findall(manifest)
        if len(current) != 1:
            raise CanaryError(f'{MANIFEST} must declare exactly one rust-version')
        if numeric(rust_version) > numeric(current[0][1]):
            manifest = RUST_VERSION.sub(lambda match: match.group(1) + rust_version + match.group(3), manifest)
    return manifest


def rewrite_readme(readme: str, pinned: str, target: str) -> str:
    """Move the README's exact install pins, which name the pinned version."""
    escaped = re.escape(pinned)
    readme = re.sub(rf'laravel-rust@={escaped}\b', f'laravel-rust@={target}', readme)
    return re.sub(rf'`laravel-rust` {escaped}\b', f'`laravel-rust` {target}', readme)


def server_image(workflow: str) -> str:
    """The published Server image digest that CI's Laravel job runs."""
    in_job = False
    for line in workflow.splitlines():
        if re.match(r'^  [a-z0-9-]+:\s*$', line):
            in_job = line.strip() == 'laravel:'
            continue
        match = SERVER_IMAGE.match(line)
        if in_job and match:
            return match.group(1)
    raise CanaryError(f'{CI_WORKFLOW} laravel job has no SERVER_IMAGE digest')


def fetch_crate(name: str) -> dict:
    request = urllib.request.Request(
        f'https://crates.io/api/v1/crates/{name}',
        headers={'User-Agent': 'durable-workflow-sdk-rust-laravel-canary (github.com/durable-workflow/sdk-rust)'},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)


def newest(crate: dict) -> tuple[str, str | None]:
    """The newest stable, non-yanked release and the Rust version it declares."""
    name = crate['crate']['max_stable_version']
    if not name:
        raise CanaryError('crates.io reports no stable release')
    version(name)
    for record in crate.get('versions', []):
        if record.get('num') == name:
            if record.get('yanked'):
                raise CanaryError(f'crates.io max_stable_version {name} is yanked')
            rust = record.get('rust_version')
            return name, rust_release(rust) if rust else None
    return name, None


def write_outputs(values: dict[str, str]) -> None:
    lines = ''.join(f'{key}={value}\n' for key, value in values.items())
    sys.stdout.write(lines)
    if output := os.environ.get('GITHUB_OUTPUT'):
        with open(output, 'a', encoding='utf-8') as handle:
            handle.write(lines)


def resolve(_arguments: argparse.Namespace) -> None:
    pinned = pinned_version((ROOT / MANIFEST).read_text())
    latest, rust_version = newest(fetch_crate(CRATE))
    workflow_latest, _ = newest(fetch_crate(WORKFLOW_CRATE))
    write_outputs({
        'pinned': pinned,
        'latest': latest,
        'latest_rust_version': rust_version or '',
        'workflow_latest': workflow_latest,
        'newer': str(numeric_or_semver_newer(latest, pinned)).lower(),
        'server_image': server_image((ROOT / CI_WORKFLOW).read_text()),
    })


def numeric_or_semver_newer(candidate: str, pinned: str) -> bool:
    def key(value: str) -> tuple:
        core, _, pre = value.split('+', 1)[0].partition('-')
        return numeric(core), (not pre, pre)
    return key(candidate) > key(pinned)


def bump(arguments: argparse.Namespace) -> None:
    target = version(arguments.version)
    rust_version = rust_release(arguments.rust_version) if arguments.rust_version else None
    manifest_path, readme_path = ROOT / MANIFEST, ROOT / README
    manifest = manifest_path.read_text()
    pinned = pinned_version(manifest)
    manifest_path.write_text(rewrite_manifest(manifest, target, rust_version))
    readme_path.write_text(rewrite_readme(readme_path.read_text(), pinned, target))
    # Resolution only: `cargo update` builds nothing and runs no build script.
    # `laravel-rust` pins its other crates exactly, so they move with it.
    subprocess.run(
        ['cargo', 'update', '--manifest-path', str(manifest_path), '--package', CRATE],
        check=True,
    )


def gh(*arguments: str, capture: bool = True) -> str:
    result = subprocess.run(['gh', *arguments], check=True, text=True,
                            stdout=subprocess.PIPE if capture else None)
    return result.stdout if capture else ''


def git(*arguments: str) -> str:
    return subprocess.run(['git', *arguments], check=True, text=True, stdout=subprocess.PIPE, cwd=ROOT).stdout


def issue_body(*, pinned: str, latest: str, workflow_latest: str, outcome: str,
               run_url: str, branch: str | None, compare_url: str | None) -> str:
    if outcome == 'success':
        result = (f'The integration builds and passes its tests, including the real-Server Laravel '
                  f'application, with `laravel-rust` {latest}.')
        action = (f'Open a pull request from [`{branch}`]({compare_url}). It moves the exact pin, the lock '
                  f'and the README install pins. Add an `integrations/laravel/CHANGELOG.md` entry, merge '
                  f'once CI passes, then release `durable-workflow-laravel` with '
                  f'`.github/workflows/release-laravel.yml`.')
    else:
        result = (f'The integration does not build or pass its tests with `laravel-rust` {latest} '
                  f'(job result: `{outcome}`). The run log and the retained artifact show the failing step.')
        action = (f'Start from [`{branch}`]({compare_url}), which already moves the pin and the lock. Adapt '
                  f'the integration to the new API, open a pull request, and merge once CI passes.')
    if branch is None:
        action = 'Rerun the canary from the Actions tab. This run did not prepare a bump branch.'
    workflow_line = ''
    if workflow_latest != latest:
        workflow_line = (f'\n`laravel-rust-workflow` is at {workflow_latest} on crates.io. `laravel-rust` '
                         f'{latest} selects its own exact `laravel-rust-workflow` release.\n')
    return (
        f'`integrations/laravel` pins `laravel-rust` ={pinned}. crates.io now has {latest}.\n\n'
        f'{result}\n{workflow_line}\n'
        f'**Next action:** {action}\n\n'
        f'This issue is complete when the pin names the newest published `laravel-rust`. The daily '
        f'canary closes it then, and updates this description when a newer release appears.\n\n'
        f'Latest run: {run_url}\n\n'
        f'<!-- laravel-rust-canary: {latest} {outcome} -->\n'
    )


def tracking_issue(repository: str) -> dict | None:
    issues = json.loads(gh('issue', 'list', '--repo', repository, '--state', 'open', '--limit', '100',
                           '--search', f'"{ISSUE_TITLE}" in:title', '--json', 'number,title,body'))
    matching = sorted((issue for issue in issues if issue['title'] == ISSUE_TITLE),
                      key=lambda issue: issue['number'])
    return matching[0] if matching else None


def push_bump_branch(latest: str, rust_version: str | None) -> str:
    """Create the bump branch once. Never rewrite it: people may add fixes there."""
    branch = BRANCH_PREFIX + latest
    exists = subprocess.run(['git', 'ls-remote', '--exit-code', '--heads', 'origin', branch],
                            cwd=ROOT, stdout=subprocess.DEVNULL).returncode == 0
    if exists:
        return branch
    bump(argparse.Namespace(version=latest, rust_version=rust_version))
    git('add', '--', str(MANIFEST), str(MANIFEST.with_name('Cargo.lock')), str(README))
    git('-c', 'user.name=Richard McDaniel', '-c', 'user.email=1130888+rmcdaniel@users.noreply.github.com',
        'commit', '--quiet', '-m', f'Update laravel-rust to {latest}',
        '-m', f'Moves the exact laravel-rust pin of durable-workflow-laravel to {latest}, with the lock '
              'and the README install pins. Prepared by the scheduled Laravel for Rust canary.')
    git('push', 'origin', f'HEAD:refs/heads/{branch}')
    return branch


def report(arguments: argparse.Namespace) -> None:
    repository = os.environ['GITHUB_REPOSITORY']
    run_url = f"{os.environ['GITHUB_SERVER_URL']}/{repository}/actions/runs/{os.environ['GITHUB_RUN_ID']}"
    pinned, latest = version(arguments.pinned), version(arguments.latest)
    if arguments.outcome not in OUTCOMES:
        raise CanaryError(f'unknown canary outcome {arguments.outcome!r}')
    issue = tracking_issue(repository)

    if not numeric_or_semver_newer(latest, pinned):
        if issue:
            gh('issue', 'close', str(issue['number']), '--repo', repository, '--comment',
               f'The pin now names `laravel-rust` {pinned}, the newest published release. {run_url}',
               capture=False)
        print(f'laravel-rust ={pinned} is the newest published release')
        return

    branch = compare_url = None
    if arguments.outcome in {'success', 'failure'}:
        try:
            branch = push_bump_branch(latest, arguments.rust_version or None)
            compare_url = f"{os.environ['GITHUB_SERVER_URL']}/{repository}/compare/main...{branch}?expand=1"
        except subprocess.CalledProcessError as error:
            print(f'::warning::could not prepare the bump branch: {error}', file=sys.stderr)
    body = issue_body(pinned=pinned, latest=latest, workflow_latest=version(arguments.workflow_latest),
                      outcome=arguments.outcome, run_url=run_url, branch=branch, compare_url=compare_url)
    if issue is None:
        gh('issue', 'create', '--repo', repository, '--title', ISSUE_TITLE, '--body', body,
           '--label', 'agent:sdk-rust', capture=False)
        return
    previous = STATE_MARKER.search(issue['body'] or '')
    gh('issue', 'edit', str(issue['number']), '--repo', repository, '--body', body, capture=False)
    # Editing a description notifies nobody, so a changed release or result also comments.
    if previous is None or previous.groups() != (latest, arguments.outcome):
        gh('issue', 'comment', str(issue['number']), '--repo', repository, '--body',
           f'`laravel-rust` {latest}: canary `{arguments.outcome}`. {run_url}', capture=False)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest='command', required=True)
    commands.add_parser('resolve').set_defaults(handler=resolve)
    bump_parser = commands.add_parser('bump')
    bump_parser.add_argument('version')
    bump_parser.add_argument('--rust-version', default='')
    bump_parser.set_defaults(handler=bump)
    report_parser = commands.add_parser('report')
    for name in ('pinned', 'latest', 'workflow-latest', 'outcome'):
        report_parser.add_argument(f'--{name}', required=True)
    report_parser.add_argument('--rust-version', default='')
    report_parser.set_defaults(handler=report)
    arguments = parser.parse_args()
    try:
        arguments.handler(arguments)
    except CanaryError as error:
        print(f'laravel-rust canary: {error}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
