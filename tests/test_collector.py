import asyncio
import gzip
import json

import pytest
from websockets.asyncio.server import serve

from observatory.bronze import StorageError
from observatory.collector import Collector, subscriptions

PREFIXES = ["192.0.2.0/24", "2001:db8::/32"]


def ris_message(number):
    data = {"id": f"m-{number}", "timestamp": 1798111636.5, "type": "UPDATE"}
    return json.dumps({"type": "ris_message", "data": data})


async def confirm(socket, skip=0, repeat=False):
    """Answer two requests (updates, observer state) with one confirmation per filter."""
    updates = json.loads(await socket.recv())["data"]
    await socket.recv()
    filters = [{"host": "rrc00", "type": "UPDATE", "prefix": p} for p in updates["prefix"]]
    filters.append({"host": "rrc00", "type": "RIS_PEER_STATE"})
    if repeat:
        filters[-1] = filters[0]
    for item in filters[: len(filters) - skip]:
        data = {"subscription": item}
        await socket.send(json.dumps({"type": "ris_subscribe_ok", "data": data}))


async def collect(tmp_path, handler, until, **options):
    async with serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        options = {"first_backoff": 0.01, **options}
        collector = Collector(
            tmp_path, PREFIXES, ("rrc00",), url=f"ws://127.0.0.1:{port}", **options
        )
        task = asyncio.create_task(collector.run())
        async with asyncio.timeout(5):
            while not until(collector) and not task.done():
                await asyncio.sleep(0.01)
        collector.stop.set()
        await task
    return collector


def events(tmp_path):
    lines = "".join(p.read_text() for p in (tmp_path / "session_log").glob("*.jsonl"))
    return [json.loads(line) for line in lines.splitlines()]


def stored_ids(tmp_path):
    rows = b"".join(gzip.open(p).read() for p in sorted((tmp_path / "ris_live").rglob("*.gz")))
    return [json.loads(row)["payload"]["data"]["id"] for row in rows.splitlines()]


def test_subscribes_to_updates_and_observer_state():
    requests = [json.loads(item)["data"] for item in subscriptions(("rrc00", "rrc01"), PREFIXES)]
    assert [(r["host"], r["type"]) for r in requests] == [
        ("rrc00", "UPDATE"),
        ("rrc00", "RIS_PEER_STATE"),
        ("rrc01", "UPDATE"),
        ("rrc01", "RIS_PEER_STATE"),
    ]
    assert requests[0]["prefix"] == PREFIXES
    assert "prefix" not in requests[1]


def test_reconnects_after_a_drop_and_records_the_gap(tmp_path):
    seen = []

    async def handler(socket):
        seen.append(socket)
        await confirm(socket)
        await socket.send(ris_message(len(seen)))
        if len(seen) == 1:
            return  # the server drops the first connection
        await socket.wait_closed()

    asyncio.run(collect(tmp_path, handler, lambda c: c.messages == 2))
    names = [e["event"] for e in events(tmp_path)]
    assert names == ["connected", "disconnected", "connected", "gap", "stopped"]
    assert stored_ids(tmp_path) == ["m-1", "m-2"]


def test_restart_records_the_time_it_was_not_running(tmp_path):
    async def handler(socket):
        await confirm(socket)
        await socket.wait_closed()

    (tmp_path / "collector_state.json").write_text('{"last_received": 1798113600.0}')
    asyncio.run(collect(tmp_path, handler, lambda c: c.connections == 1))
    [gap] = [e for e in events(tmp_path) if e["event"] == "gap"]
    assert gap["start"] == "2026-12-24T12:00:00.000+00:00"


@pytest.mark.parametrize(
    ("answer", "options", "reason"),
    [
        ({}, {"silence_seconds": 0.05}, "no data"),
        ({"skip": 1}, {"ack_seconds": 0.05}, "not confirmed"),
        ({"repeat": True}, {"ack_seconds": 0.05}, "not confirmed"),
    ],
)
def test_untrustworthy_connections_are_dropped(tmp_path, answer, options, reason):
    async def handler(socket):
        await confirm(socket, **answer)
        await socket.wait_closed()

    def dropped(collector):
        return (tmp_path / "session_log").exists() and any(
            e["event"] == "disconnected" for e in events(tmp_path)
        )

    asyncio.run(collect(tmp_path, handler, dropped, **options))
    dropped_events = [e for e in events(tmp_path) if e["event"] == "disconnected"]
    assert reason in dropped_events[0]["reason"]


def test_server_error_is_logged(tmp_path):
    async def handler(socket):
        await socket.send('{"type":"ris_error","data":{"message":"bad filter"}}')
        await socket.wait_closed()

    def dropped(collector):
        return (tmp_path / "session_log").exists()

    asyncio.run(collect(tmp_path, handler, dropped))
    assert "bad filter" in events(tmp_path)[0]["reason"]


async def stay_open(socket):
    await confirm(socket)
    await socket.wait_closed()


def test_state_is_saved_as_soon_as_coverage_starts(tmp_path):
    def connected(collector):
        if collector.connections:
            assert (tmp_path / "collector_state.json").exists()
        return collector.connections

    asyncio.run(collect(tmp_path, stay_open, connected))


def test_malformed_messages_are_kept_and_do_not_stop_collection(tmp_path):
    async def handler(socket):
        await confirm(socket)
        await socket.send('{"type":"ris_message","data":{}}')
        await socket.send('{"type":"ris_message","data":{"timestamp":"late"}}')
        await socket.send("not json")
        await socket.send(ris_message(1))
        await socket.wait_closed()

    asyncio.run(collect(tmp_path, handler, lambda c: c.messages == 4))
    rows = b"".join(gzip.open(p).read() for p in (tmp_path / "ris_live").rglob("*.gz"))
    rows = [json.loads(row) for row in rows.splitlines()]
    assert len(rows) == 4
    assert rows[2]["payload"] is None and rows[2]["payload_text"] == "not json"
    assert [e["event"] for e in events(tmp_path)].count("connected") == 1


def test_storage_failure_stops_collection(tmp_path, monkeypatch):
    async def handler(socket):
        await confirm(socket)
        await socket.send(ris_message(1))
        await socket.wait_closed()

    def full(*args):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(gzip.GzipFile, "write", full)
    with pytest.raises(StorageError):
        asyncio.run(collect(tmp_path, handler, lambda c: False))


def test_cancelling_leaves_no_task_that_still_writes(tmp_path):
    async def scenario():
        collector = Collector(tmp_path, PREFIXES)
        finished = asyncio.Event()

        async def work():
            try:
                await asyncio.sleep(60)
            finally:
                finished.set()

        task = asyncio.create_task(collector._until_stopped(work()))
        await asyncio.sleep(0.01)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        assert finished.is_set()

    asyncio.run(scenario())


def test_clock_moving_back_does_not_give_a_negative_gap(tmp_path):
    (tmp_path / "collector_state.json").write_text('{"last_received": 99999999999.0}')
    asyncio.run(collect(tmp_path, stay_open, lambda c: c.connections == 1))
    [gap] = [e for e in events(tmp_path) if e["event"] == "gap"]
    assert gap["seconds"] is None and gap["clock_moved_back"]


def test_small_clock_step_back_is_not_a_zero_gap(tmp_path):
    collector = Collector(tmp_path, PREFIXES, ("rrc00",), last_received=1000.04)
    collector._ready(1000.0, "c1")
    [gap] = [e for e in events(tmp_path) if e["event"] == "gap"]
    assert gap["seconds"] is None and gap["clock_moved_back"]


@pytest.mark.parametrize(
    "odd",
    [
        '{"type": "ris_subscribe_ok", "data": {"subscription": {"prefix": "oops"}}}',
        '{"type": "ris_subscribe_ok", "data": "oops"}',
        '{"type": "ris_message", "data": {"id": "big", "timestamp": 1' + "0" * 400 + "}}",
    ],
)
def test_odd_values_do_not_stop_collection(tmp_path, odd):
    async def handler(socket):
        await socket.send(odd)
        await confirm(socket)
        await socket.send(ris_message(1))
        await socket.wait_closed()

    collector = asyncio.run(collect(tmp_path, handler, lambda c: c.messages == 2))
    assert collector.connections == 1
