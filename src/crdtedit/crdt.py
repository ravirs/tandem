"""Sequence CRDT (RGA-style predecessor tree) with stable atom IDs, tombstones and a durable op log.

* Atom id = (counter, replica_id); the root sentinel is (0, ""). Each insert anchors to its predecessor atom.
* Siblings under the same anchor are ordered by the total order (counter, replica) DESCENDING - a newer insert
  right after X lands closest to X, which preserves sequential typing intent. Lamport rule: before creating an op the
  local counter is advanced above every counter observed, so a local insert always sorts before older siblings.
* Render = iterative depth-first traversal from the root emitting non-deleted characters. Deleted atoms stay as
  anchors (tombstones) so concurrent/late inserts under them still have a place; no tombstone GC.
* apply() is idempotent (duplicate op ids ignored, conflicting payload rejected) and tolerant of any delivery order:
  ops whose anchor/target is missing are buffered and drained when it arrives.
"""
from __future__ import annotations

import bisect
import hashlib
import json
import os
import uuid
from dataclasses import dataclass
from pathlib import Path

ROOT = (0, "")
MAX_PENDING = 50_000
MAX_TEXT = 100_000


class CRDTError(Exception):
    pass


def key(i) -> str:
    return f"{i[0]}:{i[1]}"


def _id(x) -> tuple[int, str]:
    if not (isinstance(x, (list, tuple)) and len(x) == 2 and isinstance(x[0], int) and not isinstance(x[0], bool)
            and isinstance(x[1], str) and x[0] >= 0 and len(x[1]) <= 64):
        raise CRDTError(f"malformed id {x!r}")
    return (x[0], x[1])


def normalize(op: dict) -> dict:
    """Validate shape/size and return a canonical op (lists for ids, so JSON round trips compare equal)."""
    if not isinstance(op, dict) or op.get("kind") not in ("ins", "del"):
        raise CRDTError("op must be an object with kind ins|del")
    oid = _id(op.get("op_id"))
    if oid == ROOT or oid[0] == 0:
        raise CRDTError("op id must have counter >= 1")
    if op["kind"] == "ins":
        after = _id(op.get("after"))
        ch = op.get("char")
        if not isinstance(ch, str) or len(ch) != 1:
            raise CRDTError("insert carries exactly one Unicode code point")
        if after == oid:
            raise CRDTError("self-anchored insert rejected")
        return {"kind": "ins", "op_id": list(oid), "after": list(after), "char": ch}
    return {"kind": "del", "op_id": list(oid), "target": list(_id(op.get("target")))}


@dataclass
class Atom:
    id: tuple[int, str]
    after: tuple[int, str] | None
    char: str
    deleted: bool = False


class DurableLog:
    """Append-only JSONL op log + meta (replica id). Every op is fsynced before a local edit is acknowledged."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.meta = self.path.with_suffix(".meta.json")
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if self.meta.exists():
            self.replica_id = json.loads(self.meta.read_text())["replica_id"]
        else:
            self.replica_id = uuid.uuid4().hex[:12]
            tmp = self.meta.with_suffix(".tmp")
            tmp.write_text(json.dumps({"replica_id": self.replica_id}))
            os.replace(tmp, self.meta)
        self.fh = open(self.path, "a", encoding="utf-8")

    def append(self, op: dict) -> None:
        self.fh.write(json.dumps(op, separators=(",", ":"), ensure_ascii=False) + "\n")
        self.fh.flush()
        os.fsync(self.fh.fileno())

    def load(self) -> list[dict]:
        if not self.path.exists():
            return []
        out = []
        for line in self.path.read_text(encoding="utf-8").splitlines():
            try:
                out.append(json.loads(line))
            except ValueError:
                break  # torn final line from a crash
        return out

    def close(self) -> None:
        self.fh.close()


class Replica:
    def __init__(self, replica_id: str | None = None, log: DurableLog | None = None,
                 max_pending: int = MAX_PENDING) -> None:
        self.log = log
        self.id = log.replica_id if log else (replica_id or uuid.uuid4().hex[:12])
        if replica_id and log and replica_id != log.replica_id:
            raise CRDTError("replica id does not match durable log")
        self.counter = 0
        self.atoms: dict[tuple, Atom] = {ROOT: Atom(ROOT, None, "", True)}
        self.children: dict[tuple, list] = {ROOT: []}
        self.seen: dict[str, dict] = {}
        self.order: list[dict] = []
        self.pending: dict[tuple, list[dict]] = {}
        self.pending_count = 0
        self.max_pending = max_pending
        self._vis: list | None = None
        if log:
            for op in log.load():  # restart: replay everything, counter restored above max observed
                self.apply(op, persist=False)

    @classmethod
    def open(cls, path: str | Path) -> "Replica":
        return cls(log=DurableLog(path))

    # ------------------------------------------------------------------ local edits
    def visible(self) -> list[tuple]:
        if self._vis is None:
            out, stack = [], [ROOT]
            while stack:  # iterative DFS: no recursion limit on long chains
                a = stack.pop()
                atom = self.atoms[a]
                if not atom.deleted:
                    out.append(a)
                stack.extend(self.children[a])  # ascending list -> pop() visits the largest (newest) first
            self._vis = out
        return self._vis

    def render(self) -> str:
        return "".join(self.atoms[a].char for a in self.visible())

    def _next(self) -> tuple[int, str]:
        self.counter += 1
        return (self.counter, self.id)

    def local_insert(self, index: int, text: str) -> list[dict]:
        vis = self.visible()
        if not 0 <= index <= len(vis) or len(text) > MAX_TEXT:
            raise CRDTError(f"insert index {index} outside 0..{len(vis)}")
        prev = ROOT if index == 0 else vis[index - 1]
        ops = []
        for ch in text:  # Python str iterates Unicode code points (not grapheme clusters)
            oid = self._next()
            op = {"kind": "ins", "op_id": list(oid), "after": list(prev), "char": ch}
            self.apply(op)  # persisted inside apply before we return (acknowledge)
            ops.append(op)
            prev = oid
        return ops

    def local_delete(self, index: int, count: int = 1) -> list[dict]:
        vis = self.visible()
        if count < 0 or not 0 <= index <= len(vis) - count:
            raise CRDTError(f"delete range {index}+{count} outside text of length {len(vis)}")
        ops = []
        for target in vis[index:index + count]:
            op = {"kind": "del", "op_id": list(self._next()), "target": list(target)}
            self.apply(op)
            ops.append(op)
        return ops

    # ------------------------------------------------------------------ replication
    def apply(self, raw: dict, persist: bool = True) -> bool:
        """Idempotently apply a local or remote op. Returns False for exact duplicates."""
        op = normalize(raw)
        k = key(op["op_id"])
        prior = self.seen.get(k)
        if prior is not None:
            if prior != op:
                raise CRDTError(f"op id {k} reused with a different payload")
            return False
        if self.pending_count >= self.max_pending:
            raise CRDTError("too many unresolved operations (malformed or cyclic dependencies?)")
        if persist and self.log:
            self.log.append(op)
        self.seen[k] = op
        self.order.append(op)
        self.counter = max(self.counter, op["op_id"][0])  # Lamport clock
        self._integrate(op)
        return True

    def _integrate(self, first: dict) -> None:
        work = [first]
        while work:
            op = work.pop()
            if op["kind"] == "ins":
                aid, after = tuple(op["op_id"]), tuple(op["after"])
                if after not in self.atoms:
                    self.pending.setdefault(after, []).append(op)  # wait for the anchor
                    self.pending_count += 1
                    continue
                self.atoms[aid] = Atom(aid, after, op["char"])
                bisect.insort(self.children[after], aid)
                self.children[aid] = []
                self._vis = None
                waiting = self.pending.pop(aid, [])
                self.pending_count -= len(waiting)
                work.extend(waiting)
            else:
                target = tuple(op["target"])
                if target not in self.atoms:
                    self.pending.setdefault(target, []).append(op)  # delete arrived before its insert
                    self.pending_count += 1
                    continue
                if not self.atoms[target].deleted:
                    self.atoms[target].deleted = True
                    self._vis = None

    def merge(self, ops: list[dict]) -> int:
        return sum(1 for op in ops if self.apply(op))

    def export_log(self) -> list[dict]:
        return list(self.order)

    def missing_for(self, have: set[str]) -> list[dict]:
        return [op for op in self.order if key(op["op_id"]) not in have]

    def op_keys(self) -> set[str]:
        return set(self.seen)

    def unresolved(self) -> list[dict]:
        return [op for ops in self.pending.values() for op in ops]

    def state_hash(self) -> str:
        """Convergence hash: rendered text + every atom's id and tombstone flag."""
        body = json.dumps([self.render(), sorted((key(a.id), a.deleted) for a in self.atoms.values())])
        return hashlib.sha256(body.encode()).hexdigest()[:16]

    def stats(self) -> dict:
        atoms = len(self.atoms) - 1
        tomb = sum(1 for a in self.atoms.values() if a.deleted) - 1
        return {"replica": self.id, "atoms": atoms, "visible": len(self.visible()), "tombstones": tomb,
                "tombstone_fraction": round(tomb / atoms, 3) if atoms else 0.0, "ops": len(self.order),
                "pending": self.pending_count, "counter": self.counter, "hash": self.state_hash(),
                "log_bytes": sum(len(json.dumps(o, separators=(",", ":"))) + 1 for o in self.order)}
