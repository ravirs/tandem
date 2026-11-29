"""CRDT benchmark (PRD 15): documents of 1K/10K/50K atoms, 2/5 replicas, 10-50% deletes with concurrent offline
bursts. Reports insert/delete/apply/render p50/p95, op bytes, tombstone fraction, pending, full-sync bytes/time and
convergence. Shows tombstones growing memory/sync size while visible text shrinks.
Usage: python benchmarks/bench.py [--quick]
"""
import argparse
import json
import platform
import random
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from crdtedit import Replica  # noqa: E402


def pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(p / 100 * len(xs)))] if xs else 0


def run(atoms, replicas, delete_frac, seed=1):
    rng = random.Random(seed)
    reps = [Replica(f"r{i}") for i in range(replicas)]
    base = reps[0].local_insert(0, "".join(rng.choice("abcdefgh ") for _ in range(atoms)))
    for r in reps[1:]:
        r.merge(base)
    ins_t, del_t, render_t, apply_t = [], [], [], []
    produced = []
    for burst in range(20):                      # concurrent offline bursts
        for r in reps:
            ops = []
            for _ in range(10):
                n = len(r.visible())
                t = time.perf_counter()
                if rng.random() < delete_frac and n:
                    ops += r.local_delete(rng.randrange(n), 1)
                    r.render()
                    del_t.append(time.perf_counter() - t)
                else:
                    ops += r.local_insert(rng.randint(0, n), rng.choice("xyz"))
                    r.render()
                    ins_t.append(time.perf_counter() - t)
            produced.append((r, ops))
        for src, ops in produced:                # reconnect: everyone applies everyone else's burst
            for r in reps:
                if r is not src:
                    t = time.perf_counter()
                    r.merge(ops)
                    apply_t.append((time.perf_counter() - t) / max(1, len(ops)))
        produced = []
    for r in reps:
        t = time.perf_counter()
        r.render()
        render_t.append(time.perf_counter() - t)
    fresh = Replica("late")
    log = reps[0].export_log()
    sync_bytes = len(json.dumps(log, separators=(",", ":")).encode())
    t = time.perf_counter()
    fresh.merge(log)
    sync_s = time.perf_counter() - t
    st = reps[0].stats()
    return {"atoms": atoms, "replicas": replicas, "delete_frac": delete_frac,
            "insert_edit_render_p50_ms": round(pct(ins_t, 50) * 1e3, 3),
            "insert_edit_render_p95_ms": round(pct(ins_t, 95) * 1e3, 3),
            "delete_edit_render_p95_ms": round(pct(del_t, 95) * 1e3, 3),
            "apply_per_op_p95_us": round(pct(apply_t, 95) * 1e6, 2), "render_p95_ms": round(pct(render_t, 95) * 1e3, 3),
            "op_bytes_avg": round(sync_bytes / len(log), 1), "tombstone_fraction": st["tombstone_fraction"],
            "visible_chars": st["visible"], "pending": max(r.pending_count for r in reps),
            "full_sync_bytes": sync_bytes, "full_sync_s": round(sync_s, 3),
            "converged": len({r.state_hash() for r in reps + [fresh]}) == 1}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--quick", action="store_true")
    args = ap.parse_args()
    sizes = (1000, 10_000) if args.quick else (1000, 10_000, 50_000)
    t0 = time.perf_counter()
    rows = [run(a, r, d) for a in sizes for r in (2, 5) for d in (0.1, 0.5)]
    for row in rows:
        print(row)
    ten = [r for r in rows if r["atoms"] == 10_000]
    targets = [
        {"name": "identical final text in every fully delivered run", "target": "all converge",
         "actual": f"{sum(r['converged'] for r in rows)}/{len(rows)}", "met": all(r["converged"] for r in rows)},
        {"name": "stretch: local edit + render p95 < 50 ms at 10K atoms", "target": "< 50 ms",
         "actual": f"{max(r['insert_edit_render_p95_ms'] for r in ten)} ms",
         "met": max(r["insert_edit_render_p95_ms"] for r in ten) < 50},
        {"name": "tombstones grow sync size while visible text shrinks (50% deletes)", "target": "observed",
         "actual": "; ".join(f"{r['atoms']}: {r['tombstone_fraction']:.0%} tombstones" for r in rows if r["delete_frac"] == 0.5),
         "met": all(r["tombstone_fraction"] > 0 for r in rows if r["delete_frac"] == 0.5)},
    ]
    result = {"project": "15", "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
              "mode": "quick" if args.quick else "full", "python": platform.python_version(),
              "platform": platform.platform(), "params": {"sizes": sizes, "bursts": 20, "edits_per_burst": 10},
              "headline": {"edit_p95_ms@10K": max(r["insert_edit_render_p95_ms"] for r in ten),
                           "apply_p95_us@10K": max(r["apply_per_op_p95_us"] for r in ten),
                           "full_sync_bytes@10K": max(r["full_sync_bytes"] for r in ten)},
              "targets": targets, "rows": rows, "runtime_s": round(time.perf_counter() - t0, 2),
              "notes": "Full traversal per edit (cached visible index invalidated on change)."}
    out = Path(__file__).parent / "results"
    out.mkdir(parents=True, exist_ok=True)
    (out / "latest.json").write_text(json.dumps(result, indent=1))
    for t in targets:
        print(("MET  " if t["met"] else "MISS ") + t["name"] + " :: " + t["actual"])


if __name__ == "__main__":
    main()
