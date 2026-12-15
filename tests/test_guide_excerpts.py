"""The guide's code excerpts still match the files they were copied from.

In docs/guide/index.html, a code block copied from the repository is marked
with the file it came from:

    <figure class="code" data-source="src/starter/io_manager.py"> ... <pre>...</pre>

A line that is only ``...`` marks lines left out. Every piece between those
lines must appear in the named file, compared after HTML tags are removed,
HTML entities are decoded and every run of whitespace becomes one space.
Blocks without ``data-source`` (illustrations, commands) are not checked.
"""

import html
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
GUIDE = ROOT / "docs" / "guide" / "index.html"
EXCERPT = re.compile(r'<figure class="code" data-source="([^"]+)">.*?<pre>(.*?)</pre>', re.S)


def normalise(text: str) -> str:
    return " ".join(text.split())


def excerpts() -> list[tuple[str, str]]:
    return EXCERPT.findall(GUIDE.read_text())


def test_the_guide_marks_its_excerpts():
    assert len(excerpts()) >= 20


@pytest.mark.parametrize(("source", "block"), excerpts(), ids=[s for s, _ in excerpts()])
def test_excerpt_matches_its_source(source, block):
    path = ROOT / source
    assert path.is_file(), f"the guide quotes {source}, which does not exist"
    text = normalise(path.read_text())
    code = html.unescape(re.sub(r"<[^>]+>", "", block))
    for piece in re.split(r"^\s*\.\.\.\s*$", code, flags=re.M):
        if piece.strip():
            assert normalise(piece) in text, f"not in {source}:\n{piece}"
