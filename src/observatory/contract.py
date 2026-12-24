"""Contract for RIS Live UPDATE messages.

Bronze keeps every message. Messages that break this contract go to quarantine in Silver.
"""

from ipaddress import ip_network
from typing import Any

REQUIRED: dict[str, type | tuple[type, ...]] = {
    "id": str,
    "timestamp": (int, float),
    "host": str,
    "peer": str,
    "peer_asn": str,
    "path": list,
    "announcements": list,
    "withdrawals": list,
}


def _is_prefix(value: Any) -> bool:
    if not isinstance(value, str) or "/" not in value:
        return False
    try:
        ip_network(value)
    except ValueError:
        return False
    return True


def validate(message: dict[str, Any]) -> list[str]:
    """Return the problems found in a message; an empty list means it is valid."""
    problems = []
    for field, expected in REQUIRED.items():
        if field not in message:
            problems.append(f"missing field: {field}")
        elif not isinstance(message[field], expected) or isinstance(message[field], bool):
            problems.append(f"wrong type: {field}")
    if problems:
        return problems

    announced = []
    for item in message["announcements"]:
        if not isinstance(item, dict) or not isinstance(item.get("prefixes"), list):
            return ["wrong type: announcements[].prefixes"]
        announced += item["prefixes"]

    if not announced and not message["withdrawals"]:
        problems.append("no prefixes")
    if announced and not message["path"]:
        problems.append("announcement without path")
    problems += [
        f"invalid prefix: {p}" for p in announced + message["withdrawals"] if not _is_prefix(p)
    ]
    return problems
