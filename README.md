<!-- standalone:begin -->
# Tandem

**Collaborative text editor on a sequence CRDT: offline edits, any delivery order, always converges.**

[![ci](https://github.com/ravirs/tandem/actions/workflows/ci.yml/badge.svg)](https://github.com/ravirs/tandem/actions/workflows/ci.yml) [![page](https://img.shields.io/badge/page-tandem-2a78d6)](https://ravirs.github.io/tandem/) [![license: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Collaborative editing must converge when people edit concurrently, go offline and receive operations in any order. This is a sequence CRDT with stable character ids, tombstones, dependency buffering and a durable op log, plus a two-pane browser demo.

**Highlights**

- 180 randomized 3-5 replica histories with 15% dropped, 20% duplicated and shuffled delivery all converged to identical text after anti-entropy sync.
- A replica restarted from its durable log restores its Lamport counter above every id it has seen, so it never reuses an operation id.
- Local edit + render took 2.3 ms p95 on a 10,000-character document, well under the 50 ms stretch goal.

Project page: https://ravirs.github.io/tandem/ · by [Ravindra Sawant](https://www.linkedin.com/in/ravindra-sawant-7164193/) · [all my work](https://ravirs.github.io/)
<!-- standalone:end -->

## Overview
A small **sequence CRDT** (RGA-style predecessor tree) with immutable character atoms, Lamport-ordered IDs,
tombstones, idempotent out-of-order application with dependency buffering, a durable fsynced op log, a WebSocket
relay that only forwards operations, and a **two-pane browser demo** with offline toggles and restart-from-log.
Built to a four-page product spec (requirements below).

## Quickstart
```bash
pip install -r requirements.txt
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

<!-- series:begin -->
## More systems I've built from scratch

| Area | Projects |
|---|---|
| Storage & data systems | [Strata](https://github.com/ravirs/strata) · [Tidelog](https://github.com/ravirs/tidelog) · [Floe](https://github.com/ravirs/floe) · [Flint](https://github.com/ravirs/flint) · [Watermark](https://github.com/ravirs/watermark) · [Warden](https://github.com/ravirs/warden) · [SnapshotDB](https://github.com/ravirs/snapshotdb) |
| AI infrastructure | [Nearline](https://github.com/ravirs/nearline) · [KVPager](https://github.com/ravirs/kvpager) · [Batchwise](https://github.com/ravirs/batchwise) · [Steadyhand](https://github.com/ravirs/steadyhand) · [Toolgate](https://github.com/ravirs/toolgate) |
| Distributed systems | [Quorum](https://github.com/ravirs/quorum) · [Burrow](https://github.com/ravirs/burrow) |

Everything else I build (iOS apps, ML/AI tools): **https://ravirs.github.io/**

*Built with [Claude Code](https://claude.com/claude-code) as an AI pair programmer from a written spec, then reviewed and verified with the acceptance tests and benchmarks above.*
<!-- series:end -->
