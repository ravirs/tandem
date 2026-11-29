"""Deterministic multi-replica simulator with controllable reorder / drop / duplicate delivery and full-log sync."""
from __future__ import annotations

import random

from .crdt import Replica


class Simulator:
    def __init__(self, names: list[str], seed: int = 42, drop: float = 0.0, dup: float = 0.0) -> None:
        self.rng = random.Random(seed)
        self.replicas = {n: Replica(n) for n in names}
        self.inflight: list[tuple[str, dict]] = []
        self.drop, self.dup = drop, dup
        self.stats = {"sent": 0, "dropped": 0, "duplicated": 0, "delivered": 0}

    def broadcast(self, src: str, ops: list[dict]) -> None:
        for dst in self.replicas:
            if dst == src:
                continue
            for op in ops:
                self.stats["sent"] += 1
                if self.rng.random() < self.drop:
                    self.stats["dropped"] += 1
                    continue
                self.inflight.append((dst, op))
                if self.rng.random() < self.dup:
                    self.stats["duplicated"] += 1
                    self.inflight.append((dst, op))

    def edit(self, name: str, rng: random.Random | None = None) -> list[dict]:
        """One random local edit (insert 1-3 chars or delete 1-2)."""
        rng = rng or self.rng
        r = self.replicas[name]
        n = len(r.visible())
        if n and rng.random() < 0.35:
            i = rng.randrange(n)
            ops = r.local_delete(i, min(n - i, rng.randint(1, 2)))
        else:
            ops = r.local_insert(rng.randint(0, n), "".join(rng.choice("abcdeéñ漢🙂") for _ in range(rng.randint(1, 3))))
        self.broadcast(name, ops)
        return ops

    def deliver(self, order: str = "shuffle", limit: int | None = None) -> None:
        if order == "shuffle":
            self.rng.shuffle(self.inflight)
        elif order == "reverse":
            self.inflight.reverse()
        batch, self.inflight = self.inflight[:limit], self.inflight[limit:] if limit else []
        for dst, op in batch:
            self.replicas[dst].apply(op)
            self.stats["delivered"] += 1

    def full_sync(self) -> int:
        """Anti-entropy: every replica pulls ops it lacks from every other (recovers dropped messages)."""
        moved = 0
        for a in self.replicas.values():
            for b in self.replicas.values():
                if a is not b:
                    moved += a.merge(b.missing_for(a.op_keys()))
        return moved

    def converged(self) -> bool:
        return len({r.state_hash() for r in self.replicas.values()}) == 1

    def texts(self) -> dict[str, str]:
        return {n: r.render() for n, r in self.replicas.items()}
