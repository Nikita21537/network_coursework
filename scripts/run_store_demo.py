from __future__ import annotations

import csv
import json
import shutil
import socket
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from p2pnode.config import Config
from p2pnode.dht.iterative import find_value, put_record
from p2pnode.dht.record import NodeRecord
from p2pnode.dht.record_validator import (
    RecordValidationError,
    validate_record,
)
from p2pnode.identity.node_id import node_record_key
from p2pnode.logging_setup import setup_logging
from p2pnode.node.node import Node
from p2pnode.protocol.constants import PROTOCOL_VERSION
from p2pnode.routing.lookup import lookup_node

OUT = ROOT / "state" / "stage3"


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def clean(p: Path) -> None:
    if p.exists():
        shutil.rmtree(p, ignore_errors=True)
    p.mkdir(parents=True, exist_ok=True)


def make_config(
    port: int, state: Path, bootstrap: list[str]
) -> Config:
    return Config(
        node_state_dir=state,
        listen_host="127.0.0.1",
        listen_port=port,
        bootstrap_peers=tuple(bootstrap),
        node_id_bits=256,
        k_bucket_size=3,
        alpha=3,
        connect_timeout_ms=2000,
        read_timeout_ms=3000,
        ping_timeout_ms=3000,
        max_frame_payload=65536,
        protocol_version=PROTOCOL_VERSION,
        log_level="INFO",
        record_ttl_ms=180_000,
        republish_interval_s=60.0,
        # FIX: этап 3 не требует TLS
        tls_enabled=False,
    )


def start(
    name: str, port: int, state: Path, bootstrap: list[str]
) -> Node:
    state.mkdir(parents=True, exist_ok=True)
    node = Node(make_config(port, state, bootstrap))
    node.start()
    return node


def run() -> int:
    clean(OUT)
    setup_logging("INFO", OUT / "logs")

    n = 12
    ports = [free_port() for _ in range(n)]
    nodes: list[Node] = []
    for i in range(n):
        bs = [f"127.0.0.1:{ports[0]}"] if i > 0 else []
        nodes.append(start(f"n{i}", ports[i], OUT / f"n{i}", bs))
    time.sleep(1.0)
    for i in range(1, n):
        r = nodes[i].join([f"127.0.0.1:{ports[0]}"])
        if not r.success:
            print(f"bootstrap failed n{i}")
            return 1
    time.sleep(2.0)

    # --- 1. STORE ---
    owner = nodes[1]
    record = owner.build_signed_record()
    key = node_record_key(owner.identity.node_id)
    res = put_record(owner, key, record, replication=3)
    print(
        f"[1] STORE key={key.hex()[:8]} "
        f"acked={res.acked_count}/{res.required} "
        f"success={res.success} duration={res.duration_ms}ms"
    )
    assert res.success, (
        "STORE должен подтвердиться минимум двумя репликами"
    )

    # --- 2. FIND_VALUE ---
    readers = [nd for nd in nodes if nd is not owner]
    read_ok = 0
    for reader in readers:
        vres = find_value(reader, key)
        print(
            f"[2] FIND_VALUE {reader.identity.short_id} -> "
            f"found={vres.success} rpc={vres.rpc_count} "
            f"iters={vres.iterations} "
            f"duration={vres.duration_ms}ms"
        )
        if (
            vres.success
            and vres.record.node_id == owner.identity.node_id
        ):
            read_ok += 1
        if read_ok >= 3:
            break
    assert read_ok >= 1, (
        "FIND_VALUE должен найти запись через DHT"
    )

    # --- 3. Негативные тесты ---
    neg: list[dict] = []

    bad = NodeRecord(
        node_id=record.node_id,
        identity_public_key=record.identity_public_key,
        addresses=record.addresses,
        sequence_number=record.sequence_number,
        issued_at=record.issued_at,
        expires_at=record.expires_at,
        signature=b"\xAA" * 64,
    )
    try:
        validate_record(bad, owner.verify_record_signature)
        neg.append({"test": "bad_signature", "passed": False})
    except RecordValidationError as e:
        neg.append(
            {"test": "bad_signature", "passed": True, "err": str(e)}
        )

    now = int(time.time() * 1000)
    body = NodeRecord(
        node_id=record.node_id,
        identity_public_key=record.identity_public_key,
        addresses=record.addresses,
        sequence_number=record.sequence_number + 1,
        issued_at=now - 10_000,
        expires_at=now - 1,
        signature=b"\x00" * 64,
    )
    expired = NodeRecord(
        node_id=body.node_id,
        identity_public_key=body.identity_public_key,
        addresses=body.addresses,
        sequence_number=body.sequence_number,
        issued_at=body.issued_at,
        expires_at=body.expires_at,
        signature=owner.identity.sign(body.canonical_body()),
    )
    try:
        validate_record(expired, owner.verify_record_signature)
        neg.append({"test": "expired", "passed": False})
    except RecordValidationError as e:
        neg.append(
            {"test": "expired", "passed": True, "err": str(e)}
        )

    replayed = NodeRecord(
        node_id=record.node_id,
        identity_public_key=record.identity_public_key,
        addresses=record.addresses,
        sequence_number=record.sequence_number - 1,
        issued_at=record.issued_at,
        expires_at=record.expires_at,
        signature=b"\x00" * 64,
    )
    replayed_signed = NodeRecord(
        node_id=replayed.node_id,
        identity_public_key=replayed.identity_public_key,
        addresses=replayed.addresses,
        sequence_number=replayed.sequence_number,
        issued_at=replayed.issued_at,
        expires_at=replayed.expires_at,
        signature=owner.identity.sign(replayed.canonical_body()),
    )
    rollback_rejected = not owner.store.put(
        key, replayed_signed
    )
    neg.append(
        {"test": "rollback", "passed": rollback_rejected}
    )

    for item in neg:
        status = "OK" if item["passed"] else "FAIL"
        print(f"[3] negative {item['test']}: {status}")
    assert all(item["passed"] for item in neg), (
        "негативные тесты записи"
    )

    # --- 4. Отказ хранителя ---
    holder = None
    for c in res.stored_at:
        if c.node_id == owner.identity.node_id:
            continue
        for nd in nodes:
            if nd.identity.node_id == c.node_id:
                holder = nd
                break
        if holder:
            break
    assert holder is not None, "нет удалённого хранителя"
    print(f"[4] stopping holder {holder.identity.short_id}")
    holder.stop()
    time.sleep(0.5)

    third = next(
        nd
        for nd in nodes
        if nd is not owner
        and nd is not holder
        and not nd._stop_event.is_set()
    )
    third.store.delete(key)

    vres2 = find_value(third, key)
    print(
        f"[4] FIND_VALUE after holder failure: "
        f"found={vres2.success} rpc={vres2.rpc_count}"
    )
    assert vres2.success, (
        "FIND_VALUE должен работать после отказа хранителя"
    )

    # --- 5. Lookup-метрики ---
    pairs = []
    for a in nodes:
        if a._stop_event.is_set():
            continue
        for b in nodes:
            if b is a or b._stop_event.is_set():
                continue
            if b.identity.node_id not in a.routing:
                pairs.append((a, b))
    pairs = pairs[:10]
    lookups: list[dict] = []
    for a, b in pairs:
        lr = lookup_node(a, b.identity.node_id)
        lookups.append(
            {
                "initiator": a.identity.short_id,
                "target": b.identity.short_id,
                "target_in_initiator_before": False,
                "found": lr.success,
                "rpc": lr.rpc_count,
                "iters": lr.iterations,
                "timeouts": len(lr.timeouts),
                "duration_ms": lr.duration_ms,
                # FIX: журнал по итерациям
                "asked_per_iteration": "|".join(
                    ",".join(nid.hex()[:8] for nid in iter_ids)
                    for iter_ids in lr.asked_per_iteration
                ),
            }
        )
    print(
        f"[5] lookups={len(lookups)} "
        f"success={sum(1 for x in lookups if x['found'])}"
    )

    (OUT / "store_result.json").write_text(
        json.dumps(
            {
                "key": key.hex(),
                "acked_count": res.acked_count,
                "required": res.required,
                "stored_at": [
                    c.node_id.hex() for c in res.stored_at
                ],
                "duration_ms": res.duration_ms,
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    (OUT / "negative_tests.json").write_text(
        json.dumps(neg, indent=2), encoding="utf-8"
    )
    if lookups:
        with (OUT / "lookups.csv").open(
            "w", newline=""
        ) as f:
            w = csv.DictWriter(
                f, fieldnames=list(lookups[0].keys())
            )
            w.writeheader()
            w.writerows(lookups)

    for nd in nodes:
        if not nd._stop_event.is_set():
            nd.stop()
    print("\n=== STAGE 3 DEMO PASSED ===")
    return 0


if __name__ == "__main__":
    sys.exit(run())