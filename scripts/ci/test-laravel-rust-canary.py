#!/usr/bin/env python3
"""Offline checks for scripts/ci/laravel-rust-canary.py (no network, gh or cargo)."""

import importlib.util
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location('canary', ROOT / 'scripts/ci/laravel-rust-canary.py')
canary = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(canary)


class CanaryTest(unittest.TestCase):
    def manifest(self):
        return (ROOT / canary.MANIFEST).read_text()

    def test_reads_the_committed_exact_pin(self):
        canary.version(canary.pinned_version(self.manifest()))

    def test_bump_keeps_an_exact_pin_and_only_raises_rust_version(self):
        manifest = self.manifest()
        pinned = canary.pinned_version(manifest)
        bumped = canary.rewrite_manifest(manifest, '9.8.7', '1.0')
        self.assertIn('version = "=9.8.7"', bumped)
        self.assertNotIn(f'version = "={pinned}"', bumped)
        self.assertEqual(canary.RUST_VERSION.findall(manifest), canary.RUST_VERSION.findall(bumped))
        raised = canary.rewrite_manifest(manifest, '9.8.7', '99.0')
        self.assertEqual([('rust-version = "', '99.0', '"')], canary.RUST_VERSION.findall(raised))
        self.assertEqual(manifest.count('\n'), raised.count('\n'))

    def test_padded_rust_versions_compare_numerically(self):
        self.assertEqual(canary.numeric('1.99'), canary.numeric('1.99.0'))
        manifest = 'rust-version = "1.99"\nlaravel = { package = "laravel-rust", version = "=0.1.2" }\n'
        self.assertIn('rust-version = "1.99"', canary.rewrite_manifest(manifest, '0.1.3', '1.99.0'))

    def test_readme_install_pins_move_with_the_pin(self):
        readme = 'cargo add laravel-rust@=0.1.2 --rename laravel\npins `laravel-rust` 0.1.2 exactly, not 0.1.20\n'
        self.assertEqual(
            'cargo add laravel-rust@=0.1.4 --rename laravel\npins `laravel-rust` 0.1.4 exactly, not 0.1.20\n',
            canary.rewrite_readme(readme, '0.1.2', '0.1.4'),
        )

    def test_versions_that_could_escape_a_branch_or_file_are_refused(self):
        for value in ('0.1', '0.1.4; rm -rf /', '0.1.4\n', '../0.1.4', '01.2.3', ''):
            with self.assertRaises(canary.CanaryError, msg=value):
                canary.version(value)
        for value in ('1.99\n', '1', '1.99.0.1', 'stable'):
            with self.assertRaises(canary.CanaryError, msg=value):
                canary.rust_release(value)

    def test_newer_follows_semver_precedence(self):
        self.assertTrue(canary.numeric_or_semver_newer('0.1.10', '0.1.9'))
        self.assertTrue(canary.numeric_or_semver_newer('0.2.0', '0.1.9'))
        self.assertFalse(canary.numeric_or_semver_newer('0.1.2', '0.1.2'))
        self.assertFalse(canary.numeric_or_semver_newer('0.1.1', '0.1.2'))
        self.assertTrue(canary.numeric_or_semver_newer('0.1.3', '0.1.3-rc.1'))

    def test_newest_skips_nothing_but_refuses_a_yanked_maximum(self):
        crate = {'crate': {'max_stable_version': '0.1.4'},
                 'versions': [{'num': '0.1.4', 'yanked': False, 'rust_version': '1.99'}]}
        self.assertEqual(('0.1.4', '1.99'), canary.newest(crate))
        crate['versions'][0]['yanked'] = True
        with self.assertRaises(canary.CanaryError):
            canary.newest(crate)

    def test_server_image_comes_from_the_ci_laravel_job(self):
        image = canary.server_image((ROOT / canary.CI_WORKFLOW).read_text())
        self.assertRegex(image, r'^ghcr\.io/durable-workflow/server@sha256:[0-9a-f]{64}$')
        other = '  other:\n    env:\n      SERVER_IMAGE: ghcr.io/durable-workflow/server@sha256:' + 'a' * 64 + '\n'
        with self.assertRaises(canary.CanaryError):
            canary.server_image(other)

    def test_issue_body_names_the_next_action_and_records_state(self):
        common = dict(pinned='0.1.2', latest='0.1.4', workflow_latest='0.1.4',
                      run_url='https://example.invalid/run', branch='automation/laravel-rust-0.1.4',
                      compare_url='https://example.invalid/compare')
        passed = canary.issue_body(outcome='success', **common)
        failed = canary.issue_body(outcome='failure', **common)
        self.assertIn('Open a pull request', passed)
        self.assertIn('Adapt the integration', failed)
        self.assertEqual(('0.1.4', 'success'), canary.STATE_MARKER.search(passed).groups())
        self.assertEqual(('0.1.4', 'failure'), canary.STATE_MARKER.search(failed).groups())
        no_branch = canary.issue_body(outcome='cancelled', **{**common, 'branch': None, 'compare_url': None})
        self.assertIn('Rerun the canary', no_branch)


if __name__ == '__main__':
    unittest.main()
