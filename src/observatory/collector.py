"""Collects RIS Live messages for Türkiye's address blocks into Bronze files.

Run: python -m observatory.collector --minutes 10
"""

import argparse
import asyncio
import fcntl
import json
import signal
import time
import uuid
from contextlib import suppress
from dataclasses import dataclass, field
from ipaddress import ip_network
from pathlib import Path

from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

from observatory.bronze import BronzeWriter, envelope, iso, recover, storage
from observatory.prefixes import load

URL = "wss://ris-live.ripe.net/v1/ws/?client=turkiye-internet-observatory"
HOSTS = ("rrc00", "rrc01", "rrc03")
MAX_BACKOFF = 60


class StreamError(Exception):
    """The connection is open but cannot be trusted; reconnect."""


def subscriptions(hosts: tuple[str, ...], prefixes: list[str]) -> list[str]:
    """Two filters per collector: route updates for our blocks, and observer session changes."""
    options = {"includeRaw": False, "acknowledge": True}
    filters = []
    for host in hosts:
        filters.append(
            {"host": host, "type": "UPDATE", "prefix": prefixes, "moreSpecific": True}
        )
        filters.append({"host": host, "type": "RIS_PEER_STATE"})
    return [
        json.dumps({"type": "ris_subscribe", "data": {**item, "socketOptions": options}})
        for item in filters
    ]


def filter_key(item: dict) -> tuple:
    """Identify one confirmed filter; the server confirms each address block separately."""
    prefix = item.get("prefix")
    return item.get("host"), item.get("type"), prefix and str(ip_network(prefix))


@dataclass
class Collector:
    root: Path
    prefixes: list[str]
    hosts: tuple[str, ...] = HOSTS
    url: str = URL
    silence_seconds: float = 60
    ack_seconds: float = 30
    flush_seconds: float = 10
    rotate_seconds: int = 300
    first_backoff: float = 1
    messages: int = 0
    connections: int = 0
    lag: float = 0
    last_received: float | None = None
    stop: asyncio.Event = field(default_factory=asyncio.Event)

    def __post_init__(self) -> None:
        self.writer = BronzeWriter(self.root / "ris_live", self.rotate_seconds)
        self.state = self.root / "collector_state.json"
        self.backoff = self.first_backoff

    def log(self, event: str, **details) -> None:
        """Connection history. Gaps recorded here mean 'we were not listening', not 'outage'."""
        now = time.time()
        record = {"at": iso(now), "event": event, **details}
        path = self.root / "session_log" / f"date={iso(now)[:10]}.jsonl"
        with storage():
            path.parent.mkdir(parents=True, exist_ok=True)
            with open(path, "a") as file:
                file.write(json.dumps(record) + "\n")
        print(json.dumps(record), flush=True)

    def save(self) -> None:
        self.writer.flush()
        if self.last_received:
            temporary = self.state.with_suffix(".tmp")
            with storage():
                temporary.write_text(json.dumps({"last_received": self.last_received}))
                temporary.replace(self.state)

    async def run(self) -> None:
        if self.state.exists():
            self.last_received = json.loads(self.state.read_text())["last_received"]
        for path, intact in recover(self.writer.root):
            self.log("file_recovered", file=str(path.relative_to(self.root)), intact=intact)
        try:
            while not self.stop.is_set():
                reason = await self._until_stopped(self._connection())
                if self.stop.is_set():
                    break
                self.log("disconnected", reason=reason, retry_in=self.backoff)
                await self._until_stopped(asyncio.sleep(self.backoff))
                self.backoff = min(self.backoff * 2, MAX_BACKOFF)
        finally:
            self.writer.close()
            self.save()
            self.log("stopped", messages=self.messages)

    async def _until_stopped(self, work) -> str | None:
        task = asyncio.ensure_future(work)
        stopping = asyncio.ensure_future(self.stop.wait())
        try:
            await asyncio.wait({task, stopping}, return_when=asyncio.FIRST_COMPLETED)
        finally:  # also when we are cancelled: nothing may write after the files are closed
            for item in (task, stopping):
                item.cancel()
            results = await asyncio.gather(task, stopping, return_exceptions=True)
        error = results[0]
        if isinstance(error, asyncio.CancelledError) or error is None:
            return None
        if isinstance(error, (OSError, WebSocketException, StreamError, UnicodeDecodeError)):
            return f"{type(error).__name__}: {error}"[:300]
        raise error

    async def _connection(self) -> None:
        connection_id = uuid.uuid4().hex[:12]
        waiting = {
            filter_key({"host": host, "type": kind, "prefix": prefix})
            for host in self.hosts
            for kind, prefix in [("RIS_PEER_STATE", None), *(("UPDATE", p) for p in self.prefixes)]
        }
        async with connect(self.url, max_size=None, close_timeout=2) as socket:
            for request in subscriptions(self.hosts, self.prefixes):
                await socket.send(request)
            deadline = time.monotonic() + self.ack_seconds
            next_save = time.monotonic() + self.flush_seconds
            try:
                while True:
                    text = await self._receive(socket, deadline if waiting else None, len(waiting))
                    now = time.time()
                    kind, data = self._parse(text)
                    if kind == "ris_subscribe_ok" and waiting:
                        try:
                            waiting.discard(filter_key(data["subscription"]))
                        except (ValueError, KeyError, TypeError, AttributeError):
                            self._store(text, now, connection_id, kind, data)
                        if not waiting:
                            self._ready(now, connection_id)
                    elif kind == "ris_error":
                        raise StreamError(f"server error: {data}")
                    elif kind in ("ris_message", None):
                        self._store(text, now, connection_id, kind, data)
                        if not waiting:
                            self.last_received = now
                    if time.monotonic() >= next_save:
                        self.save()
                        next_save = time.monotonic() + self.flush_seconds
            finally:
                self.save()

    async def _receive(self, socket, deadline: float | None, waiting: int) -> str:
        limit = self.silence_seconds
        if deadline is not None:
            limit = min(limit, deadline - time.monotonic())
        try:
            async with asyncio.timeout(limit):
                return await socket.recv(decode=True)
        except TimeoutError:
            if deadline is not None and time.monotonic() >= deadline:
                raise StreamError(f"{waiting} subscriptions were not confirmed") from None
            raise StreamError(f"no data for {self.silence_seconds} s") from None

    @staticmethod
    def _parse(text: str) -> tuple[str | None, object]:
        """Return the message type and data; type None means the text is not a usable message."""
        try:
            message = json.loads(text)
            return message["type"], message.get("data")
        except (ValueError, KeyError, TypeError, AttributeError):
            return None, None

    def _store(self, text: str, now: float, connection_id: str, kind: str | None, data) -> None:
        """Keep everything, even what we cannot read; Silver decides what goes to quarantine."""
        self.writer.write(envelope(text, now, connection_id, is_json=kind is not None), now)
        self.messages += 1
        sent = data.get("timestamp") if isinstance(data, dict) else None
        if isinstance(sent, (int, float)):
            with suppress(OverflowError):
                self.lag = now - sent

    def _ready(self, now: float, connection_id: str) -> None:
        """Every filter is confirmed: coverage is complete from here on."""
        self.connections += 1
        self.backoff = self.first_backoff
        self.log("connected", connection_id=connection_id, hosts=list(self.hosts))
        if self.last_received:
            seconds = now - self.last_received
            clock = {"clock_moved_back": True} if seconds < 0 else {}
            self.log(
                "gap",
                start=iso(self.last_received),
                end=iso(now),
                seconds=None if clock else round(seconds, 1),
                **clock,
            )
        self.last_received = now
        self.save()


async def report(collector: Collector, every: float = 60) -> None:
    before = 0
    while True:
        await asyncio.sleep(every)
        rate = (collector.messages - before) / every
        before = collector.messages
        print(f"{collector.messages} messages, {rate:.1f}/s, lag {collector.lag:.1f} s", flush=True)


async def main_async(args: argparse.Namespace) -> None:
    prefixes, source = await asyncio.to_thread(load, args.data / "reference" / "tr_prefixes.json")
    collector = Collector(args.data / "bronze", prefixes, tuple(args.hosts))
    collector.log("started", prefixes=len(prefixes), prefix_source=source)
    loop = asyncio.get_running_loop()
    for name in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(name, collector.stop.set)
    if args.minutes:
        loop.call_later(args.minutes * 60, collector.stop.set)
    reporter = asyncio.create_task(report(collector))
    try:
        await collector.run()
    finally:
        reporter.cancel()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data", type=Path, default=Path("data"))
    parser.add_argument("--hosts", nargs="+", default=list(HOSTS), help="RIS collectors")
    parser.add_argument("--minutes", type=float, help="stop after this long (default: never)")
    args = parser.parse_args()
    args.data.mkdir(parents=True, exist_ok=True)
    with open(args.data / ".collector.lock", "w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit("A collector is already writing to this folder.") from None
        asyncio.run(main_async(args))


if __name__ == "__main__":
    main()
