"""Relay + two-replica demo UI on one loopback websockets server.

  /relay        CRDT relay: stores each document's op history (dedup by op id) and fans ops out to other clients.
                It never decides text order - replicas do.
  /ui/<name>    browser <-> local replica channel (edits in, rendered state out)
  /             the minimal two-pane editor page
Each UI replica (A, B) is a real Python CRDT replica with its own durable log; it talks to /relay over a real
WebSocket client connection that the "offline" toggle closes and reopens.
"""
from __future__ import annotations

import asyncio
import json
from http import HTTPStatus
from pathlib import Path

from websockets.asyncio.client import connect
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

from .crdt import CRDTError, Replica, key
from .sync import ProtocolError, chunks, decode, encode

STATIC = Path(__file__).parent / "static" / "index.html"


class Relay:
    def __init__(self) -> None:
        self.history: dict[str, list[dict]] = {}
        self.keys: dict[str, set[str]] = {}
        self.clients: dict[str, set] = {}

    async def handle(self, ws) -> None:
        doc = None
        try:
            async for raw in ws:
                try:
                    msg = decode(raw)
                except ProtocolError as exc:
                    await ws.send(json.dumps({"type": "error", "error": str(exc)}))
                    continue
                doc = msg["doc"]
                self.clients.setdefault(doc, set()).add(ws)
                hist, seen = self.history.setdefault(doc, []), self.keys.setdefault(doc, set())
                if msg["type"] == "ops":
                    fresh = []
                    for op in msg["ops"]:
                        k = key(op.get("op_id", ["?", "?"])) if isinstance(op, dict) else None
                        if k and k not in seen:
                            seen.add(k)
                            hist.append(op)
                            fresh.append(op)
                    if fresh:
                        for other in list(self.clients[doc] - {ws}):
                            try:
                                await other.send(encode({"type": "ops", "doc": doc, "ops": fresh}))
                            except ConnectionClosed:
                                self.clients[doc].discard(other)
                elif msg["type"] == "sync_request":
                    have = set(map(str, msg["have"]))
                    for part in chunks([op for op in hist if key(op["op_id"]) not in have]):
                        await ws.send(encode({"type": "sync_reply", "doc": doc, "ops": part}))
        except ConnectionClosed:
            pass
        finally:
            if doc:
                self.clients.get(doc, set()).discard(ws)


class UIReplica:
    """A named replica with a durable log, an online/offline relay link and any number of browser views."""

    def __init__(self, name: str, data_dir: Path, relay_url: str, doc: str = "demo") -> None:
        self.name, self.path, self.relay_url, self.doc = name, data_dir / f"{name}.log", relay_url, doc
        self.replica = Replica.open(self.path)
        self.online = True
        self.views: set = set()
        self.link = None
        self.task: asyncio.Task | None = None
        self.events: list[str] = []

    def note(self, text: str) -> None:
        self.events = (self.events + [text])[-8:]

    async def start_link(self) -> None:
        if self.task is None or self.task.done():
            self.task = asyncio.create_task(self._link())

    async def _link(self) -> None:
        try:
            async with connect(self.relay_url) as ws:
                self.link = ws
                await ws.send(encode({"type": "hello", "doc": self.doc, "replica": self.replica.id}))
                for part in chunks(self.replica.export_log()):  # full-log push; relay dedups
                    await ws.send(encode({"type": "ops", "doc": self.doc, "ops": part}))
                await ws.send(encode({"type": "sync_request", "doc": self.doc, "have": sorted(self.replica.op_keys())}))
                self.note("connected to relay, full sync")
                async for raw in ws:
                    msg = json.loads(raw)
                    if msg.get("type") in ("ops", "sync_reply"):
                        try:
                            n = self.replica.merge(msg["ops"])
                        except CRDTError as exc:
                            self.note(f"rejected remote op: {exc}")
                            continue
                        if n:
                            self.note(f"applied {n} remote op(s)")
                            await self.push_state()
        except (OSError, ConnectionClosed):
            pass
        finally:
            self.link = None

    async def set_online(self, on: bool) -> None:
        self.online = on
        if on:
            await self.start_link()
        elif self.link is not None:
            await self.link.close()
            if self.task:
                await asyncio.wait([self.task], timeout=2)
        self.note("online" if on else "offline: edits stay local")
        await self.push_state()

    async def edit(self, index: int, delete: int, insert: str) -> None:
        ops = []
        if delete:
            ops += self.replica.local_delete(index, delete)
        if insert:
            ops += self.replica.local_insert(index, insert)
        if ops and self.link is not None:
            await self.link.send(encode({"type": "ops", "doc": self.doc, "ops": ops}))
        await self.push_state()

    async def restart(self) -> None:
        """Simulate a process restart: drop memory, rebuild from the durable log (no reused ids)."""
        self.replica.log.close()
        self.replica = Replica.open(self.path)
        self.note(f"restarted from durable log ({len(self.replica.order)} ops, counter {self.replica.counter})")
        if self.link is not None:
            await self.link.close()
        if self.online:
            await self.start_link()
        await self.push_state()

    def state(self) -> dict:
        tail = [f"{op['kind']} {op['op_id'][0]}@{op['op_id'][1][:6]}" + (f" '{op['char']}'" if op["kind"] == "ins" else "")
                for op in self.replica.order[-6:]]
        return {"type": "state", "replica": self.name, "text": self.replica.render(), "online": self.online,
                "connected": self.link is not None, "stats": self.replica.stats(), "log_tail": tail,
                "events": self.events}

    async def push_state(self) -> None:
        for v in list(self.views):
            try:
                await v.send(json.dumps(self.state()))
            except ConnectionClosed:
                self.views.discard(v)


async def run_ui(host: str = "127.0.0.1", port: int = 8765, data_dir: str = "crdt-data") -> None:
    if host not in ("127.0.0.1", "localhost"):
        raise ValueError("loopback only")
    relay = Relay()
    replicas: dict[str, UIReplica] = {}
    data = Path(data_dir)
    data.mkdir(parents=True, exist_ok=True)

    def http(connection, request):
        if request.path in ("/", "/index.html"):
            resp = connection.respond(HTTPStatus.OK, STATIC.read_text(encoding="utf-8"))
            del resp.headers["Content-Type"]
            resp.headers["Content-Type"] = "text/html; charset=utf-8"
            return resp
        if not (request.path == "/relay" or request.path.startswith("/ui/")):
            return connection.respond(HTTPStatus.NOT_FOUND, "not found\n")
        return None

    async def handler(ws) -> None:
        path = ws.request.path
        if path == "/relay":
            await relay.handle(ws)
            return
        name = path.rsplit("/", 1)[-1]
        rep = replicas.get(name)
        if rep is None:
            await ws.close(code=1008, reason="unknown replica")
            return
        rep.views.add(ws)
        await ws.send(json.dumps(rep.state()))
        try:
            async for raw in ws:
                try:
                    m = json.loads(raw)
                    if m.get("type") == "edit":
                        await rep.edit(int(m["index"]), int(m.get("delete", 0)), str(m.get("insert", ""))[:10_000])
                    elif m.get("type") == "online":
                        await rep.set_online(bool(m["value"]))
                    elif m.get("type") == "restart":
                        await rep.restart()
                except (ValueError, KeyError, CRDTError, ProtocolError) as exc:
                    await ws.send(json.dumps({"type": "error", "error": str(exc)}))
                    await rep.push_state()
        except ConnectionClosed:
            pass
        finally:
            rep.views.discard(ws)

    async with serve(handler, host, port, process_request=http, max_size=1 << 20) as server:
        real_port = server.sockets[0].getsockname()[1]
        for name in ("A", "B"):
            replicas[name] = UIReplica(name, data, f"ws://{host}:{real_port}/relay")
            await replicas[name].start_link()
        print(f"CRDT demo: open http://{host}:{real_port}/  (relay ws://{host}:{real_port}/relay, logs in {data}/)",
              flush=True)
        await asyncio.Future()


async def run_relay(host: str = "127.0.0.1", port: int = 8766) -> None:
    relay = Relay()
    async with serve(relay.handle, host, port, max_size=1 << 20):
        print(f"relay on ws://{host}:{port}", flush=True)
        await asyncio.Future()
