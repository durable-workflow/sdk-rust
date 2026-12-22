import importlib.util
from html import unescape
import json
from pathlib import Path
import re
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).parent))
import asset_versions  # noqa: E402

spec = importlib.util.spec_from_file_location("docs_identity", Path(__file__).with_name("prepare-docs-identity.py"))
identity = importlib.util.module_from_spec(spec)
spec.loader.exec_module(identity)


class DocumentationIdentity(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        (self.root / "index.html").write_text('<html><head></head><body><!-- dw:header --><main id="main-content"><strong>Rust SDK<!-- dw:version --></strong><pre><!-- dw:example --></pre><a href="https://github.com/durable-workflow/sdk-rust/blob/main/examples/hello_world.rs">Example</a></main><!-- dw:footer --></body></html>')
        self.api = self.root / "api.html"
        self.content = '<nav class="sidebar"><a href="#method.example">Method</a></nav><main><rustdoc-search></rustdoc-search><h1 id="method.example">Example API</h1><pre>fn example()</pre></main>'
        self.api.write_text('<html><head><meta name="generator" content="rustdoc"></head><body class="rustdoc mod">' + self.content + '</body></html>')

    def test_static_chrome_preserves_generated_api_search_and_anchors(self):
        self.assertEqual(identity.prepare(self.root), 2)
        rendered = self.api.read_text()
        self.assertIn(self.content, rendered)
        self.assertIn('class="rustdoc mod dw-reference"', rendered)
        self.assertEqual(rendered.count('class="dw-site-header"'), 1)
        self.assertEqual(rendered.count('class="dw-site-footer"'), 1)
        self.assertEqual(rendered.count('<h1'), 1)
        self.assertNotIn('src="/status.js"', rendered)
        before = {p.name:p.read_bytes() for p in self.root.iterdir()}
        identity.prepare(self.root)
        self.assertEqual(before, {p.name:p.read_bytes() for p in self.root.iterdir()})

    def test_a_changed_stylesheet_gets_a_new_address(self):
        (self.root / 'layout.css').write_text('a {}')
        (self.root / 'static').mkdir()
        (self.root / 'static/rustdoc-0123abcd.css').write_text('b {}')
        links = '<link rel="stylesheet" href="/layout.css"><link href="static/rustdoc-0123abcd.css"><script src="/missing.js"></script><a href="/layout.css">'
        self.api.write_text(links)
        self.assertEqual(asset_versions.version_assets(self.root), 1)
        first = self.api.read_text()
        self.assertRegex(first, r'^<link rel="stylesheet" href="/layout\.css\?v=[0-9a-f]{10}">')
        self.assertEqual(first[first.index('<link href'):], links[links.index('<link href'):])
        self.assertEqual(asset_versions.version_assets(self.root), 0)
        self.api.write_text(links)
        (self.root / 'layout.css').write_text('a { color: red }')
        asset_versions.version_assets(self.root)
        self.assertNotEqual(self.api.read_text(), first)

    def test_published_identity_drives_badge_and_example_links(self):
        revision = 'a' * 40
        (self.root / "__build.json").write_text(json.dumps({'version':'4.12.0', 'source_revision':revision}))
        identity.prepare(self.root)
        html = (self.root / "index.html").read_text()
        self.assertIn('Rust SDK 4.12.0</strong>', html)
        self.assertIn('/blob/' + revision + '/examples/', html)
        self.assertNotIn('/blob/main/examples/', html)

    def test_the_page_shows_the_marked_lines_of_the_example(self):
        identity.prepare(self.root)
        code = identity.excerpt(identity.EXAMPLE.read_text())
        self.assertTrue(12 <= len(code.splitlines()) <= 18, code)
        self.assertLessEqual(max(map(len, code.splitlines())), 68)
        page = (self.root / 'index.html').read_text()
        shown = re.sub(r'<[^>]+>', '', page.split('<pre>')[1].split('</pre>')[0])
        self.assertEqual(unescape(shown), code + '\n')
        with self.assertRaisesRegex(ValueError, 'homepage:start'):
            identity.excerpt('fn main() {}')

    def test_go_link_in_landing_and_api_navigation(self):
        identity.prepare(self.root)
        link = '<a href="https://go.durable-workflow.com/">Go</a>'
        for page in (self.root / 'index.html', self.api):
            rendered = page.read_text()
            for region in ('header', 'footer'):
                with self.subTest(page=page.name, region=region):
                    chrome = rendered.split(f'<!-- dw:{region}:start -->')[1]
                    self.assertIn(link, chrome.split(f'<!-- dw:{region}:end -->')[0])

    def test_sdk_links_in_shared_order(self):
        identity.prepare(self.root)
        sdk_links = [
            'href="https://go.durable-workflow.com/">Go<',
            'href="https://php.durable-workflow.com/">PHP<',
            'href="https://python.durable-workflow.com/">Python<',
            'href="/" aria-current="page">Rust',
            'href="https://typescript.durable-workflow.com/">TypeScript<',
        ]
        for page in (self.root / 'index.html', self.api):
            rendered = page.read_text()
            for region in ('header', 'footer'):
                with self.subTest(page=page.name, region=region):
                    chrome = rendered.split(f'<!-- dw:{region}:start -->')[1].split(f'<!-- dw:{region}:end -->')[0]
                    positions = [chrome.find(link) for link in sdk_links]
                    self.assertNotIn(-1, positions)
                    self.assertEqual(positions, sorted(positions))

    def test_redirects_remain_untouched(self):
        redirect = self.root / 'redirect.html'
        original = '<meta http-equiv="refresh" content="0;URL=api.html">'
        redirect.write_text(original)
        identity.prepare(self.root)
        self.assertEqual(redirect.read_text(), original)

    def test_malformed_or_linked_page_refuses_before_any_write(self):
        before = (self.root / 'index.html').read_bytes()
        self.api.write_text(self.api.read_text().replace('</body>', '</body></body>'))
        with self.assertRaisesRegex(ValueError, 'ambiguous footer'):
            identity.prepare(self.root)
        self.assertEqual((self.root / 'index.html').read_bytes(), before)
        self.api.unlink()
        self.api.symlink_to(self.root / 'index.html')
        with self.assertRaisesRegex(ValueError, 'regular file'):
            identity.prepare(self.root)
        self.assertEqual((self.root / 'index.html').read_bytes(), before)


if __name__ == '__main__':
    unittest.main()
