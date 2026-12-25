import json

import pytest

from observatory.upload import UploadError, upload


class FakeVolume:
    def __init__(self):
        self.files = {}
        self.folders = set()

    def __call__(self, command, *args):
        if command == "mkdirs":
            self.folders.add(args[0])
        elif command == "ls":
            assert args[0] in self.folders
            found = [
                {"name": path.rpartition("/")[2], "is_directory": False, "size": size}
                for path, size in self.files.items()
                if path.rpartition("/")[0] == args[0]
            ]
            return json.dumps(found)
        elif command == "cp":
            source, target = args
            assert target not in self.files
            with open(source, "rb") as file:
                self.files[target] = len(file.read())
        return ""


@pytest.fixture
def root(tmp_path):
    for hour, name in (("15", "a.jsonl.gz"), ("15", "b.jsonl.gz"), ("16", "c.jsonl.gz")):
        folder = tmp_path / "date=2026-12-24" / f"hour={hour}"
        folder.mkdir(parents=True, exist_ok=True)
        (folder / name).write_bytes(b"data")
    return tmp_path


def test_sends_each_file_once_and_keeps_folders(root):
    volume = FakeVolume()
    assert upload(root, "vol", volume, log=lambda _: None) == 3
    assert "vol/date=2026-12-24/hour=16/c.jsonl.gz" in volume.files
    assert upload(root, "vol", volume, log=lambda _: None) == 0


def test_ignores_unfinished_files(root):
    folder = root / "date=2026-12-24" / "hour=16"
    for suffix in ("open", "recovering", "corrupt"):
        (folder / f"d.jsonl.gz.{suffix}").write_bytes(b"half")
    assert upload(root, "vol", FakeVolume(), log=lambda _: None) == 3


def test_stops_when_a_file_has_a_different_size(root):
    volume = FakeVolume()
    volume.files["vol/date=2026-12-24/hour=15/a.jsonl.gz"] = 99
    with pytest.raises(UploadError, match="Nothing was overwritten"):
        upload(root, "vol", volume, log=lambda _: None)
    assert volume.files["vol/date=2026-12-24/hour=15/a.jsonl.gz"] == 99


def test_an_error_is_not_read_as_an_empty_folder(root):
    def broken(*_):
        raise UploadError("not signed in")

    with pytest.raises(UploadError, match="not signed in"):
        upload(root, "vol", broken, log=lambda _: None)
