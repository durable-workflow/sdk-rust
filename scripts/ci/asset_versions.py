#!/usr/bin/env python3
"""Give the site's own stylesheets and scripts an address that changes with their content.

The CDN and browsers keep these files for hours. Without this, a new page is shown
with the old stylesheet after a deployment.
"""
from __future__ import annotations

import re
import sys
from hashlib import sha256
from pathlib import Path

ADDRESS = re.compile(r'(<(?:link|script)\b[^>]*\b(?:href|src)=")([^"?#:]+\.(?:css|js))(")')
HASHED = re.compile(r'[.-][0-9a-f]{8}\.')  # the generator already names these by content


def version_assets(root: Path) -> int:
    """Add `?v=` and the start of the file's hash to every address of a file in `root`."""
    root = root.resolve()
    versions: dict[Path, str] = {}
    changed = 0
    for page in sorted(root.rglob('*.html')):
        def address(match: re.Match[str]) -> str:
            if HASHED.search(match[2]):
                return match[0]
            base = root if match[2].startswith('/') else page.parent
            file = (base / match[2].lstrip('/')).resolve()
            if not file.is_relative_to(root) or not file.is_file():
                return match[0]
            if file not in versions:
                versions[file] = sha256(file.read_bytes()).hexdigest()[:10]
            return f'{match[1]}{match[2]}?v={versions[file]}{match[3]}'

        html = page.read_text(encoding='utf-8')
        result = ADDRESS.sub(address, html)
        if result != html:
            page.write_text(result, encoding='utf-8')
            changed += 1
    return changed


if __name__ == '__main__':
    print(f'Added asset versions to {version_assets(Path(sys.argv[1]))} pages.')
