"""The support tickets in practice/tickets/: each folder is complete, and each
answer quotes evidence that is really in that ticket's attachments.

A ticket folder holds ticket.md (the customer's message), reply.md (left for
the reader to write), answer.md, and the files the customer attached. An
answer's code blocks quote lines of those attachments; at least one quoted
line must appear in them word for word, so an answer cannot point at evidence
that is not there.
"""

import re
from pathlib import Path

import pytest

TICKETS = Path(__file__).resolve().parents[1] / "practice" / "tickets"
OWN_FILES = {"ticket.md", "answer.md", "reply.md"}
FOLDERS = sorted(p for p in TICKETS.iterdir() if p.is_dir())


def attachments(folder: Path) -> list[str]:
    """Every line of every attached file."""
    lines = []
    for path in sorted(folder.iterdir()):
        if path.is_file() and path.name not in OWN_FILES:
            lines += path.read_text().splitlines()
    return lines


def quoted_lines(answer: str) -> list[str]:
    """The non-blank lines inside the answer's ``` blocks."""
    blocks = re.findall(r"^```\n(.*?)^```", answer, flags=re.M | re.S)
    return [line.strip() for block in blocks for line in block.splitlines() if line.strip()]


def test_there_are_six_to_eight_tickets():
    assert 6 <= len(FOLDERS) <= 8


@pytest.mark.parametrize("folder", FOLDERS, ids=[f.name for f in FOLDERS])
def test_ticket_is_complete_and_quotes_its_evidence(folder):
    for name in OWN_FILES:
        assert (folder / name).is_file(), f"{folder.name}: {name} is missing"
    assert attachments(folder), f"{folder.name}: no evidence attached"
    reply = (folder / "reply.md").read_text()
    assert "Owner: write your reply to the customer here" in reply  # left for the reader
    evidence = attachments(folder)
    found = [q for q in quoted_lines((folder / "answer.md").read_text()) if len(q) >= 20]
    found = [q for q in found if any(q in line for line in evidence)]
    assert found, f"{folder.name}: answer.md quotes no line of the attached evidence"
