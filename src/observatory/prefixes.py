"""Address blocks registered in Türkiye, from the RIPEstat country resource list."""

import json
import time
import urllib.request
from http.client import HTTPException
from ipaddress import collapse_addresses, ip_address, ip_network, summarize_address_range
from pathlib import Path

URL = (
    "https://stat.ripe.net/data/country-resource-list/data.json"
    "?resource=TR&sourceapp=turkiye-internet-observatory"
)
DOWNLOAD_SECONDS = 60


def download() -> str:
    """The socket timeout covers one read only, so limit the whole download as well."""
    deadline = time.monotonic() + DOWNLOAD_SECONDS
    body = b""
    with urllib.request.urlopen(URL, timeout=30) as response:
        while piece := response.read1(1 << 16):
            body += piece
            if time.monotonic() > deadline:
                raise TimeoutError("RIPEstat download took too long")
    return body.decode()


def to_prefixes(resources: dict[str, list[str]]) -> list[str]:
    """Turn blocks and address ranges into the smallest equivalent list of CIDR prefixes."""
    result = []
    for family in ("ipv4", "ipv6"):
        networks = []
        for item in resources[family]:
            if "-" in item:
                first, last = (ip_address(part.strip()) for part in item.split("-"))
                networks += summarize_address_range(first, last)
            else:
                networks.append(ip_network(item))
        result += [str(network) for network in collapse_addresses(networks)]
    return result


def load(cache: Path) -> tuple[list[str], str]:
    """Download the list; fall back to the last good copy if RIPEstat is unavailable."""
    try:
        text = download()
        prefixes = to_prefixes(json.loads(text)["data"]["resources"])
        if not prefixes:
            raise ValueError("RIPEstat returned no address blocks")
    except (OSError, HTTPException, ValueError, KeyError, TypeError) as error:
        if not cache.exists():
            raise RuntimeError("no address blocks: download failed and no saved copy") from error
        return to_prefixes(json.loads(cache.read_text())["data"]["resources"]), "saved copy"
    cache.parent.mkdir(parents=True, exist_ok=True)
    temporary = cache.with_suffix(".tmp")
    temporary.write_text(text)
    temporary.replace(cache)
    return prefixes, "download"


def export_csv(cache: Path, target: Path) -> int:
    """Write the saved list as one block per line, for use in SQL."""
    blocks = to_prefixes(json.loads(cache.read_text())["data"]["resources"])
    target.write_text("\n".join(["block", *blocks]) + "\n")
    return len(blocks)


if __name__ == "__main__":
    reference = Path("data/reference")
    count = export_csv(reference / "tr_prefixes.json", reference / "tr_blocks.csv")
    print(f"{count} blocks written to {reference / 'tr_blocks.csv'}")
