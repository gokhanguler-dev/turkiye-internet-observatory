"""Bronze files: messages exactly as received, plus when and on which connection they arrived."""

import gzip
import json
import zlib
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

OPEN_SUFFIX = ".open"


class StorageError(Exception):
    """The disk refused a write. Collection must stop: retrying the connection cannot help."""


@contextmanager
def storage():
    try:
        yield
    except OSError as error:
        raise StorageError(f"cannot write Bronze data: {error}") from error


def iso(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, UTC).isoformat(timespec="milliseconds")


def envelope(text: str, received_at: float, connection_id: str, is_json: bool = True) -> str:
    """Wrap the original text without re-encoding it, so Bronze keeps the source unchanged."""
    fields = {"received_at": iso(received_at), "connection_id": connection_id}
    if not is_json or "\n" in text:  # one message must stay one line
        return json.dumps({**fields, "payload": None, "payload_text": text}) + "\n"
    head = json.dumps(fields)
    return f'{head[:-1]}, "payload": {text}}}\n'


class BronzeWriter:
    """Writes gzip JSON Lines, partitioned by UTC arrival hour.

    A file keeps the .open suffix until it is complete, so readers can ignore unfinished files.
    """

    def __init__(self, root: Path, rotate_seconds: int = 300):
        self.root = root
        self.rotate_seconds = rotate_seconds
        self._file = None
        self._path: Path | None = None
        self._slot: int | None = None
        self._failed = False

    def write(self, line: str, received_at: float) -> None:
        slot = int(received_at // self.rotate_seconds)
        if slot != self._slot:
            self.close()
        with storage():
            if not self._file:
                self._open(received_at, slot)
            with self._mark_failure():
                self._file.write(line.encode())

    def flush(self) -> None:
        if self._file:
            with storage(), self._mark_failure():
                self._file.flush()

    @contextmanager
    def _mark_failure(self):
        try:
            yield
        except OSError:
            self._failed = True
            raise

    def close(self) -> None:
        file, path, failed = self._file, self._path, self._failed
        self._file = self._path = self._slot = None
        if file:
            with storage():  # on failure the file keeps .open and is recovered at next start
                file.close()
                if not failed:
                    path.rename(path.with_suffix(""))

    def _open(self, received_at: float, slot: int) -> None:
        now = datetime.fromtimestamp(received_at, UTC)
        folder = self.root / f"date={now:%Y-%m-%d}" / f"hour={now:%H}"
        folder.mkdir(parents=True, exist_ok=True)
        self._path = folder / f"{now:%Y%m%dT%H%M%S%f}.jsonl.gz{OPEN_SUFFIX}"
        self._file = gzip.open(self._path, "xb", compresslevel=6)
        self._slot = slot
        self._failed = False


def read_complete_lines(path: Path) -> tuple[bytes, bool]:
    """Return every whole line, and whether the data was intact up to where it ends."""
    decoder = zlib.decompressobj(wbits=31)
    data = bytearray()
    intact = True
    content = path.read_bytes()
    for i in range(len(content)):  # byte by byte: an error hides the output of its whole piece
        try:
            data += decoder.decompress(content[i : i + 1])
        except zlib.error:
            intact = False
            break
    return bytes(data[: data.rfind(b"\n") + 1]), intact


def recover(root: Path) -> list[tuple[Path, bool]]:
    """Finish files left open by a crash. A damaged original is kept as .corrupt."""
    recovered = []
    with storage():
        for path in sorted(root.rglob(f"*{OPEN_SUFFIX}")):
            final = path.with_suffix("")
            temporary = path.with_suffix(".recovering")
            lines, intact = read_complete_lines(path)
            with gzip.open(temporary, "wb", compresslevel=6) as target:
                target.write(lines)
            temporary.rename(final)
            if intact:
                path.unlink()
            else:
                path.rename(path.with_suffix(".corrupt"))
            recovered.append((final, intact))
    return recovered
