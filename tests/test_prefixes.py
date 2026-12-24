import io
import json

import pytest

from observatory import prefixes


def test_ranges_and_neighbours_become_minimal_prefixes():
    resources = {
        "ipv4": ["192.0.2.0/25", "192.0.2.128/25", "198.51.100.0-198.51.100.191"],
        "ipv6": ["2001:db8::/33", "2001:db8:8000::/33"],
    }
    assert prefixes.to_prefixes(resources) == [
        "192.0.2.0/24",
        "198.51.100.0/25",
        "198.51.100.128/26",
        "2001:db8::/32",
    ]


def test_saved_copy_is_used_when_download_fails(tmp_path, monkeypatch):
    def fail(*args, **kwargs):
        raise OSError("offline")

    monkeypatch.setattr(prefixes.urllib.request, "urlopen", fail)
    cache = tmp_path / "tr.json"
    with pytest.raises(RuntimeError):
        prefixes.load(cache)
    cache.write_text(json.dumps({"data": {"resources": {"ipv4": ["192.0.2.0/24"], "ipv6": []}}}))
    assert prefixes.load(cache) == (["192.0.2.0/24"], "saved copy")


def test_export_csv_writes_minimal_blocks(tmp_path):
    cache, target = tmp_path / "tr.json", tmp_path / "tr.csv"
    resources = {"ipv4": ["192.0.2.0/25", "192.0.2.128/25"], "ipv6": ["2001:db8::/32"]}
    cache.write_text(json.dumps({"data": {"resources": resources}}))
    assert prefixes.export_csv(cache, target) == 2
    assert target.read_text() == "block\n192.0.2.0/24\n2001:db8::/32\n"


VALID = b'{"data": {"resources": {"ipv4": ["198.51.100.0/24"], "ipv6": []}}}'


class Response(io.BytesIO):
    """A server that keeps sending small pieces."""

    def read1(self, size=-1):
        return super().read1(4)


@pytest.mark.parametrize(
    ("body", "limit"), [(b'{"data": {"resour', 60), (b'{"data": null}', 60), (VALID, -1)]
)
def test_cut_off_or_endless_download_uses_the_saved_copy(tmp_path, monkeypatch, body, limit):
    monkeypatch.setattr(prefixes.urllib.request, "urlopen", lambda *a, **k: Response(body))
    monkeypatch.setattr(prefixes, "DOWNLOAD_SECONDS", limit)
    cache = tmp_path / "tr.json"
    cache.write_text(json.dumps({"data": {"resources": {"ipv4": ["192.0.2.0/24"], "ipv6": []}}}))
    assert prefixes.load(cache) == (["192.0.2.0/24"], "saved copy")
