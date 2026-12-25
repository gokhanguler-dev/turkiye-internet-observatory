"""Send finished Bronze files to a Databricks volume. Files that are already there are skipped."""

import argparse
import json
import subprocess
from collections.abc import Callable
from pathlib import Path

VOLUME = "dbfs:/Volumes/workspace/internet_observatory/landing/ris_live"
PROFILE = "internet-observatory"

Run = Callable[..., str]


class UploadError(Exception):
    pass


def databricks(profile: str) -> Run:
    def run(*args: str) -> str:
        command = ["databricks", "fs", *args, "--profile", profile]
        try:
            result = subprocess.run(command, capture_output=True, text=True, timeout=600)
        except (OSError, subprocess.TimeoutExpired) as error:
            raise UploadError(f"cannot run the Databricks CLI: {error}") from error
        if result.returncode:
            raise UploadError(result.stderr.strip() or f"exit code {result.returncode}")
        return result.stdout

    return run


def remote_sizes(run: Run, folder: str) -> dict[str, int]:
    """Create the folder if needed, then list it. Creating first keeps real errors visible."""
    run("mkdirs", folder)
    files = json.loads(run("ls", folder, "--output", "json") or "[]") or []
    return {file["name"]: file["size"] for file in files if not file["is_directory"]}


def upload(root: Path, volume: str, run: Run, log: Callable[[str], None] = print) -> int:
    """Copy new files, keeping the date=/hour= folders. Return how many were sent."""
    sent = 0
    folders = sorted({path.parent for path in root.rglob("*.jsonl.gz")})
    for folder in folders:
        target = f"{volume}/{folder.relative_to(root).as_posix()}"
        existing = remote_sizes(run, target)
        for path in sorted(folder.glob("*.jsonl.gz")):  # unfinished files end in .open
            size = path.stat().st_size
            if path.name not in existing:
                run("cp", str(path), f"{target}/{path.name}")
                log(f"sent     {path.name}  {size:,} bytes")
                sent += 1
            elif existing[path.name] != size:
                raise UploadError(
                    f"{path.name}: {existing[path.name]} bytes in Databricks, {size} here. "
                    "Nothing was overwritten."
                )
            else:
                log(f"skipped  {path.name}  already there")
    return sent


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=Path("data"))
    parser.add_argument("--volume", default=VOLUME)
    parser.add_argument("--profile", default=PROFILE, help="Databricks CLI profile")
    args = parser.parse_args()
    root = args.data / "bronze" / "ris_live"
    if not root.is_dir():
        raise SystemExit(f"{root} not found: run the collector first")
    try:
        sent = upload(root, args.volume.rstrip("/"), databricks(args.profile))
    except UploadError as error:
        raise SystemExit(f"upload stopped: {error}") from error
    print(f"{sent} new file(s) sent")


if __name__ == "__main__":
    main()
