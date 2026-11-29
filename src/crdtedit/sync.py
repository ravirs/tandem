"""Bounded JSON messages for the relay protocol: hello, ops, sync_request, sync_reply."""
from __future__ import annotations

import json
import re

MAX_MESSAGE = 1 << 20
MAX_OPS_PER_MESSAGE = 5000
DOC_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


class ProtocolError(Exception):
    pass


def encode(msg: dict) -> str:
    data = json.dumps(msg, separators=(",", ":"), ensure_ascii=False)
    if len(data.encode()) > MAX_MESSAGE:
        raise ProtocolError("message too large")
    return data


def decode(raw: str | bytes) -> dict:
    if len(raw) > MAX_MESSAGE:
        raise ProtocolError("message too large")
    try:
        msg = json.loads(raw)
    except ValueError as exc:
        raise ProtocolError("invalid JSON") from exc
    if not isinstance(msg, dict) or msg.get("type") not in ("hello", "ops", "sync_request", "sync_reply"):
        raise ProtocolError("unknown message type")
    if not DOC_RE.match(str(msg.get("doc", ""))):
        raise ProtocolError("bad document id")
    if msg["type"] in ("ops", "sync_reply"):
        if not isinstance(msg.get("ops"), list) or len(msg["ops"]) > MAX_OPS_PER_MESSAGE:
            raise ProtocolError("ops must be a bounded list")
    if msg["type"] == "sync_request" and not isinstance(msg.get("have"), list):
        raise ProtocolError("sync_request needs a 'have' list of op ids")
    return msg


def chunks(ops: list[dict], size: int = MAX_OPS_PER_MESSAGE):
    for i in range(0, len(ops), size):
        yield ops[i:i + size]
