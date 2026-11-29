"""CLI: crdt demo | simulate --scenario F --seed N | ui [--port] | relay."""
from __future__ import annotations

import argparse
import asyncio
import json
import tempfile
from pathlib import Path

from .crdt import Replica
from .simulator import Simulator


def demo() -> int:
    with tempfile.TemporaryDirectory() as d:
        a, b = Replica.open(Path(d) / "A.log"), Replica.open(Path(d) / "B.log")
        b.merge(a.local_insert(0, "hello world"))
        print(f"1) shared start: A={a.render()!r} B={b.render()!r}")
        a_ops = a.local_insert(5, ",") + a.local_delete(6, 6) + a.local_insert(6, " there")  # A offline
        b_ops = b.local_insert(11, "!") + b.local_delete(0, 1) + b.local_insert(0, "H")      # B offline
        print(f"2) offline edits: A={a.render()!r} B={b.render()!r}")
        b.merge(list(reversed(a_ops)) + a_ops[:3])                  # reversed + duplicated delivery
        a.merge(b_ops + b_ops)
        print(f"3) reconnect (reversed, duplicated): A={a.render()!r} B={b.render()!r} "
              f"identical={a.state_hash() == b.state_hash()}")
        print(f"   tombstones retained as anchors: {a.stats()['tombstones']} of {a.stats()['atoms']} atoms")
        counter = a.counter
        a.log.close()
        a2 = Replica.open(Path(d) / "A.log")
        nxt = a2.local_insert(0, ">")[0]["op_id"]
        print(f"4) A restarted from its durable log: text intact={a2.render()[1:] == b.render()}, counter restored "
              f"to {a2.counter - 1} (was {counter}); next id {nxt} never reuses an old one")
        c = Replica("C")
        late = a_ops[-1]                                            # anchored to a char C has never seen
        c.apply(late)
        print(f"5) child insert delivered before its anchor: pending={c.pending_count}; after full log: ", end="")
        c.merge(b.export_log())
        print(f"pending={c.pending_count}, text={c.render()!r}")
    sim = Simulator(["r1", "r2", "r3", "r4"], seed=7, drop=0.2, dup=0.2)
    for _ in range(200):
        sim.edit(sim.rng.choice(list(sim.replicas)))
        if sim.rng.random() < 0.3:
            sim.deliver(limit=5)
    sim.deliver()
    sim.full_sync()
    print(f"6) 4 replicas, 200 random edits, 20% drop + 20% duplicate + shuffled delivery, then anti-entropy sync: "
          f"converged={sim.converged()} text length={len(next(iter(sim.texts().values())))}")
    return 0


def simulate(path: str, seed: int) -> int:
    sc = json.loads(Path(path).read_text())
    sim = Simulator(sc["replicas"], seed=seed, drop=sc.get("drop", 0.0), dup=sc.get("dup", 0.0))
    first = sim.replicas[sc["replicas"][0]]
    sim.broadcast(first.id, first.local_insert(0, sc.get("initial", "")))
    sim.deliver("fifo")
    for st in sc["steps"]:
        r = sim.replicas[st["replica"]]
        if "insert" in st:
            sim.broadcast(r.id, r.local_insert(st["insert"][0], st["insert"][1]))
        elif "delete" in st:
            sim.broadcast(r.id, r.local_delete(st["delete"][0], st["delete"][1]))
        elif "random" in st:
            for _ in range(st["random"]):
                sim.edit(r.id)
        print(f"  {st['replica']} -> {r.render()!r}")
    sim.deliver(sc.get("delivery", "shuffle"))
    sim.full_sync()
    print(json.dumps({"texts": sim.texts(), "converged": sim.converged(), "network": sim.stats}, ensure_ascii=False))
    return 0 if sim.converged() else 1


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="crdt")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("demo")
    s = sub.add_parser("simulate")
    s.add_argument("--scenario", required=True)
    s.add_argument("--seed", type=int, default=42)
    u = sub.add_parser("ui")
    u.add_argument("--port", type=int, default=8765)
    u.add_argument("--data", default="crdt-data")
    r = sub.add_parser("relay")
    r.add_argument("--port", type=int, default=8766)
    args = ap.parse_args(argv)
    if args.cmd == "demo":
        return demo()
    if args.cmd == "simulate":
        return simulate(args.scenario, args.seed)
    from .server import run_relay, run_ui  # noqa: PLC0415 - websockets only needed for network modes
    try:
        asyncio.run(run_ui(port=args.port, data_dir=args.data) if args.cmd == "ui" else run_relay(port=args.port))
    except KeyboardInterrupt:
        pass
    return 0
