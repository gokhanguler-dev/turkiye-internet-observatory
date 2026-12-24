import copy
import json
from pathlib import Path

import pytest

from observatory.contract import validate

LINES = (Path(__file__).parent / "fixtures" / "messages.jsonl").read_text().splitlines()
MESSAGES = [json.loads(line) for line in LINES]


@pytest.mark.parametrize("message", MESSAGES, ids=lambda m: m["id"])
def test_valid_messages(message):
    assert validate(message) == []


@pytest.mark.parametrize(
    ("field", "value", "problem"),
    [
        ("id", None, "wrong type: id"),
        ("timestamp", "now", "wrong type: timestamp"),
        ("path", [], "announcement without path"),
        ("announcements", [], "no prefixes"),
        ("announcements", ["x"], "wrong type: announcements[].prefixes"),
        ("withdrawals", ["198.51.100.999/24"], "invalid prefix: 198.51.100.999/24"),
        ("withdrawals", ["198.51.100.1/24"], "invalid prefix: 198.51.100.1/24"),
    ],
)
def test_broken_messages(field, value, problem):
    message = copy.deepcopy(MESSAGES[0])
    message[field] = value
    assert validate(message) == [problem]


def test_missing_field():
    message = copy.deepcopy(MESSAGES[0])
    del message["peer"]
    assert validate(message) == ["missing field: peer"]
