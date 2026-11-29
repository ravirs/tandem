# Architecture — Collaborative CRDT Editor

```
browser textarea ─(prefix/suffix diff → {index, delete, insert})─► /ui/<name> ─► UIReplica
UIReplica: visible-position → atom IDs ─► Replica.local_insert/delete ─► op ─► DurableLog.append(fsync) ─► integrate
           ─(online)─► /relay {ops} ─► Relay: dedup by op id, store history, fan out to other clients (no ordering!)
remote op ─► Replica.apply: normalize/validate ─► seen? (same payload: ignore | different: reject) ─► Lamport counter
           ─► anchor/target present? integrate : buffer in pending[missing id] ─► drain dependents iteratively
render ─► iterative DFS from ROOT; children sorted by (counter, replica); newest sibling first; skip tombstones
reconnect ─► push full local log + sync_request{have: op ids} ─► sync_reply{missing ops}
restart ─► DurableLog.load() replays every op (persist=False) ─► counter = max observed ⇒ never reuses an id
```
* Op shapes: `ins {op_id, after, char}` (op id = atom id) and `del {op_id, target}`; ids are `[counter, replica]`.
* Safety caps: one code point per insert, ids ≤ 64-char replica names, bounded messages (1 MiB, ≤ 5,000 ops),
  self-anchors rejected, unresolved (e.g. cyclic) ops capped and reported via `unresolved()`.
* Convergence hash = sha256(rendered text + every atom id with its tombstone flag).
