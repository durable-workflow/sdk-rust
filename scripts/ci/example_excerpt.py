"""Render the marked lines of an example file for a portal's start page."""
from html import escape
import re
import textwrap

KEYWORDS = {
    '//': r'async|await|fn|let|pub|return|if|func|nil',
    '#': r'class|def|return|yield',
}


def excerpt(source: str, comment: str = '//') -> str:
    """Return the lines between `homepage:start` and `homepage:end`."""
    mark = re.escape(comment)
    blocks = re.findall(rf'^[ \t]*{mark} homepage:start\n(.*?)^[ \t]*{mark} homepage:end$', source, re.M | re.S)
    if not blocks:
        raise ValueError('the example has no homepage:start and homepage:end lines')
    return '\n\n'.join(textwrap.dedent(block).strip('\n') for block in blocks).expandtabs(4)


def render(code: str, comment: str = '//') -> str:
    """Give every line its indent, so that a narrow screen can wrap it."""
    token = re.compile(rf'(?P<comment>{re.escape(comment)}.*)|(?P<string>"[^"]*")|\b(?P<keyword>{KEYWORDS[comment]})\b')

    def highlight(line: str) -> str:
        html, position = '', 0
        for match in token.finditer(line):
            html += escape(line[position:match.start()])
            html += f'<span class="dw-code-{match.lastgroup}">{escape(match[0])}</span>'
            position = match.end()
        return html + escape(line[position:])

    return ''.join(
        f'<span class="dw-code-line" style="--indent:{len(line) - len(line.lstrip())}">{highlight(line)}\n</span>'
        for line in code.splitlines())
