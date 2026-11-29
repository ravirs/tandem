"""Acceptance tests T01-T05 (PRD 15) plus a real WebSocket relay round trip."""
import asyncio
import json
import random

import pytest

from crdtedit import CRDTError, Replica, Simulator


def test_t01_local_insert_delete_chain_empty_and_unicode():
    r = Replica("A")
    assert r.render() == ""
    r.local_insert(0, "acd")
    r.local_insert(1, "b")                      # middle
    r.local_insert(4, "e")                      # end
    r.local_insert(0, ">")                      # start
    assert r.render() == ">abcde"
    r.local_delete(0, 1)
    r.local_delete(2, 2)
    assert r.render() == "abe"
    r.local_insert(3, "é漢🙂")                    # code points, multi-character chain
    assert r.render() == "abeé漢🙂" and len(r.visible()) == 6
    with pytest.raises(CRDTError):
        r.local_insert(99, "x")
    with pytest.raises(CRDTError):
        r.local_delete(5, 5)


def test_t02_concurrent_same_anchor_same_delete_and_insert_under_deleted_anchor():
    for order in (0, 1):
        a, b = Replica("A"), Replica("B")
        base = a.local_insert(0, "xy")
        b.merge(base)
        ops_a = a.local_insert(1, "1") + a.local_delete(0, 1)      # A: insert after x, delete x
        ops_b = b.local_insert(1, "2") + b.local_delete(0, 1)      # B: same anchor, same delete
        y = b.visible()[-1]
        ops_b += b.local_delete(len(b.visible()) - 1, 1)           # B deletes y ...
        under_y = {"kind": "ins", "op_id": [a.counter + 1, "A"], "after": list(y), "char": "!"}
        a.apply(under_y)                                            # ... while A inserts under y
        ops_a.append(under_y)
        if order:
            a.merge(ops_b); b.merge(ops_a)
        else:
            b.merge(ops_a); a.merge(ops_b)
        assert a.render() == b.render() and a.state_hash() == b.state_hash()
        assert "!" in a.render() and "x" not in a.render() and "y" not in a.render()


def test_t03_out_of_order_duplicates_buffering_and_payload_collision():
    src = Replica("S")
    ops = src.local_insert(0, "hello") + src.local_delete(1, 2)
    dst = Replica("D")
    dst.apply(ops[3])                                               # child before predecessor
    dst.apply(ops[6])                                               # delete before its target exists
    assert dst.pending_count == 2 and dst.render() == ""
    for op in ops[:3]:
        dst.apply(op)
    assert dst.apply(ops[0]) is False                               # duplicate ignored
    dst.merge(ops)                                                  # rest + more duplicates
    assert dst.pending_count == 0 and dst.render() == src.render() == "hlo"
    forged = dict(ops[0], char="Z")
    with pytest.raises(CRDTError):
        dst.apply(forged)                                           # same op id, different payload


def test_t04_offline_edits_restart_from_durable_log_and_reconnect(tmp_path):
    a, b = Replica.open(tmp_path / "A.log"), Replica.open(tmp_path / "B.log")
    b.merge(a.local_insert(0, "base"))
    offline_a = a.local_insert(4, "-a1") + a.local_delete(0, 1)
    b.local_insert(0, "b1:")
    max_counter = a.counter
    a.log.close()
    a = Replica.open(tmp_path / "A.log")                            # restart from the durable log
    assert a.render() == "ase-a1" and a.counter == max_counter
    new = a.local_insert(0, "#")
    assert new[0]["op_id"][0] > max_counter                         # no reused local id
    a.merge(b.missing_for(a.op_keys()))                             # full sync on reconnect
    b.merge(a.missing_for(b.op_keys()))
    assert a.render() == b.render() and a.op_keys() == b.op_keys()
    assert all(op in a.export_log() for op in offline_a)


@pytest.mark.parametrize("n", [3, 4, 5])
def test_t05_randomized_histories_converge_over_100_seeds_and_malformed_caps(n):
    for seed in range(100 if n == 3 else 40):
        sim = Simulator([f"r{i}" for i in range(n)], seed=seed, drop=0.15, dup=0.2)
        rng = random.Random(seed)
        for _ in range(rng.randint(20, 60)):
            sim.edit(rng.choice(list(sim.replicas)), rng)
            if rng.random() < 0.3:
                sim.deliver(limit=rng.randint(1, 6))
        sim.deliver("shuffle")
        sim.full_sync()
        assert sim.converged(), f"seed {seed}: {sim.texts()}"
    r = Replica("X", max_pending=3)
    with pytest.raises(CRDTError):
        r.apply({"kind": "ins", "op_id": [1, "q"], "after": [1, "q"], "char": "a"})    # self anchor
    r.apply({"kind": "ins", "op_id": [1, "p"], "after": [2, "p"], "char": "a"})        # cycle: p1 after p2 ...
    r.apply({"kind": "ins", "op_id": [2, "p"], "after": [1, "p"], "char": "b"})        # ... and p2 after p1
    assert r.render() == "" and len(r.unresolved()) == 2                               # never applied, reported
    r.apply({"kind": "del", "op_id": [3, "p"], "target": [9, "z"]})
    with pytest.raises(CRDTError):
        r.apply({"kind": "del", "op_id": [4, "p"], "target": [10, "z"]})               # cap on unresolved ops
    for bad in ({"kind": "ins", "op_id": [1, "q"], "after": [0, ""], "char": "ab"},
                {"kind": "nope"}, {"kind": "del", "op_id": ["x", 1], "target": [1, "a"]}):
        with pytest.raises(CRDTError):
            r.apply(bad)


def test_websocket_relay_roundtrip(tmp_path):
    from websockets.asyncio.client import connect
    from websockets.asyncio.server import serve

    from crdtedit.server import Relay
    from crdtedit.sync import encode

    async def main():
        relay = Relay()
        async with serve(relay.handle, "127.0.0.1", 0) as srv:
            url = f"ws://127.0.0.1:{srv.sockets[0].getsockname()[1]}"
            a, b = Replica("A"), Replica("B")
            ops = a.local_insert(0, "hi there")
            async with connect(url) as wa, connect(url) as wb:
                await wb.send(encode({"type": "hello", "doc": "d", "replica": "B"}))
                await asyncio.sleep(0.05)
                await wa.send(encode({"type": "ops", "doc": "d", "ops": ops}))
                msg = json.loads(await asyncio.wait_for(wb.recv(), 5))
                b.merge(msg["ops"])
                await wb.send(encode({"type": "sync_request", "doc": "d", "have": []}))
                reply = json.loads(await asyncio.wait_for(wb.recv(), 5))
                assert reply["type"] == "sync_reply" and len(reply["ops"]) == len(ops)
                await wa.send("not json")
                err = json.loads(await asyncio.wait_for(wa.recv(), 5))
                assert err["type"] == "error"
            assert b.render() == a.render() == "hi there"
    asyncio.run(main())
