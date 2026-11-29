# 15 · Collaborative CRDT Editor

A small **sequence CRDT** (RGA-style predecessor tree) with immutable character atoms, Lamport-ordered IDs,
tombstones, idempotent out-of-order application with dependency buffering, a durable fsynced op log, a WebSocket
relay that only forwards operations, and a **two-pane browser demo** with offline toggles and restart-from-log.
PRD: `claudeprojects/15_collaborative_crdt_editor.pdf`.

## Quickstart
```bash
cd projects/15-crdt-editor
PYTHONPATH=src python -m crdtedit demo                                    # scripted convergence story
PYTHONPATH=src python -m crdtedit simulate --scenario examples/concurrent.json --seed 42
PYTHONPATH=src python -m crdtedit ui --port 8765                          # open http://127.0.0.1:8765/
python -m pytest -q && python benchmarks/bench.py --quick
```

## Requirement status
| Req | Pri | Status | Evidence |
|---|---|---|---|
| FR-01 atoms, anchors, tombstones, Unicode code points | P0 | ✅ pass | T01 |
| FR-02 relay/simulator replication, idempotent, any order | P0 | ✅ pass | T03, T05, relay round-trip test |
| FR-03 deterministic render, convergence | P0 | ✅ pass | T02, T05 (180 randomized histories) |
| FR-04 durable log, restart, no reused IDs, pending count | P0 | ✅ pass | T04 |
| FR-05 two-browser UI with offline toggle + convergence status | P1 | ✅ pass | UI smoke test, demo |

## Benchmark
`benchmarks/bench.py`: 1K/10K(/50K full) atoms, 2/5 replicas, 10%/50% deletes, 20 concurrent offline bursts. Reports
edit+render p50/p95, apply per op, render, op bytes, tombstone fraction, pending, full-sync bytes/time, convergence.

## Limitations
One plain-text document, trusted local peers, no auth/encryption, no tombstone GC, cursor presence or undo.
See [docs/architecture.md](docs/architecture.md).
