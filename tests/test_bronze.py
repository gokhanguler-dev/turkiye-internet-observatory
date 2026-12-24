import gzip
import json

import pytest

from observatory.bronze import BronzeWriter, StorageError, envelope, recover

T0 = 1798113600.0  # 2026-12-24 12:00:00 UTC


def test_envelope_keeps_original_text():
    original = '{"type":"ris_message","data":{"timestamp":1798111636.10}}'
    line = envelope(original, T0, "c1")
    assert original in line
    assert json.loads(line)["received_at"] == "2026-12-24T12:00:00.000+00:00"
    assert json.loads(line)["payload"] == json.loads(original)


def test_rotation_partitions_by_arrival_hour(tmp_path):
    writer = BronzeWriter(tmp_path, rotate_seconds=300)
    for offset in (0, 299, 300, 3600):
        writer.write(f"{offset}\n", T0 + offset)
    writer.close()
    files = sorted(tmp_path.rglob("*.gz"))
    assert [f.parent.name for f in files] == ["hour=12", "hour=12", "hour=13"]
    assert gzip.open(files[0]).read() == b"0\n299\n"
    assert not list(tmp_path.rglob("*.open"))


def test_recover_keeps_complete_lines_after_crash(tmp_path):
    writer = BronzeWriter(tmp_path)
    writer.write("first\n", T0)
    writer.write("second\n", T0)
    writer.write("cut off", T0)
    writer.flush()  # the process dies here: the file is never closed
    [(path, intact)] = recover(tmp_path)
    assert intact
    assert gzip.open(path).read() == b"first\nsecond\n"
    assert not list(tmp_path.rglob("*.open"))


def test_corrupt_original_is_kept(tmp_path):
    good = gzip.compress(b"first\nsecond\n")
    path = tmp_path / "a.jsonl.gz.open"
    path.write_bytes(good[:-8] + b"wrongcrc")
    [(final, intact)] = recover(tmp_path)
    assert not intact
    assert gzip.open(final).read() == b"first\nsecond\n"
    assert (tmp_path / "a.jsonl.gz.corrupt").read_bytes() == good[:-8] + b"wrongcrc"


def test_failed_close_never_publishes_the_file(tmp_path, monkeypatch):
    close = gzip.GzipFile.close

    def full(file):
        close(file)
        raise OSError(28, "No space left on device")

    writer = BronzeWriter(tmp_path)
    writer.write("first\n", T0)
    with monkeypatch.context() as patch:
        patch.setattr(gzip.GzipFile, "close", full)
        with pytest.raises(StorageError):
            writer.close()
    writer.close()
    assert not list(tmp_path.rglob("*.gz"))
    assert len(list(tmp_path.rglob("*.open"))) == 1


def test_file_is_not_published_after_a_failed_flush(tmp_path, monkeypatch):
    def full(file, *args):
        raise OSError(28, "No space left on device")

    writer = BronzeWriter(tmp_path)
    writer.write("first\n", T0)
    with monkeypatch.context() as patch:
        patch.setattr(gzip.GzipFile, "flush", full)
        with pytest.raises(StorageError):
            writer.flush()
    writer.close()  # space is available again, but the content can no longer be trusted
    assert not list(tmp_path.rglob("*.gz"))
    assert list(tmp_path.rglob("*.open"))


def test_indented_message_stays_on_one_line():
    line = envelope('{\n  "type": "ris_message"\n}', T0, "c1")
    assert line.count("\n") == 1
    assert json.loads(line)["payload_text"] == '{\n  "type": "ris_message"\n}'
