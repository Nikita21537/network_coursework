from __future__ import annotations

import time

import pytest

from p2pnode.dht.record import NodeRecord
from p2pnode.dht.store import DHTStore
from p2pnode.identity.node_id import Identity, node_record_key


@pytest.fixture()
def identity(tmp_path):
    return Identity.load_or_create(tmp_path / "id")


def _verify(pubkey: bytes, msg: bytes, sig: bytes) -> bool:
    return Identity.verify_with_key(pubkey, sig, msg)


def _record(identity, seq=1, ttl_ms=180_000):
    now = int(time.time() * 1000)
    body = NodeRecord(
        node_id=identity.node_id,
        identity_public_key=identity.public_key,
        addresses=("127.0.0.1:9000",),
        sequence_number=seq,
        issued_at=now,
        expires_at=now + ttl_ms,
        signature=b"\x00" * 64,
    )
    return NodeRecord(
        node_id=body.node_id,
        identity_public_key=body.identity_public_key,
        addresses=body.addresses,
        sequence_number=body.sequence_number,
        issued_at=body.issued_at,
        expires_at=body.expires_at,
        signature=identity.sign(body.canonical_body()),
    )


def test_put_and_get(tmp_path, identity):
    store = DHTStore(tmp_path / "s", _verify)
    key = node_record_key(identity.node_id)
    rec = _record(identity)
    assert store.put(key, rec) is True
    assert store.get(key) == rec


def test_put_rejects_bad_signature(tmp_path, identity):
    store = DHTStore(tmp_path / "s", _verify)
    key = node_record_key(identity.node_id)
    rec = _record(identity)
    bad = NodeRecord(
        node_id=rec.node_id,
        identity_public_key=rec.identity_public_key,
        addresses=rec.addresses,
        sequence_number=rec.sequence_number,
        issued_at=rec.issued_at,
        expires_at=rec.expires_at,
        signature=b"\xAA" * 64,
    )
    assert store.put(key, bad) is False
    assert store.get(key) is None


def test_rollback_rejected(tmp_path, identity):
    store = DHTStore(tmp_path / "s", _verify)
    key = node_record_key(identity.node_id)
    newer = _record(identity, seq=2)
    older = _record(identity, seq=1)
    assert store.put(key, newer) is True
    assert store.put(key, older) is False
    assert store.get(key) == newer


def test_persistence(tmp_path, identity):
    path = tmp_path / "s"
    store1 = DHTStore(path, _verify)
    key = node_record_key(identity.node_id)
    rec = _record(identity)
    store1.put(key, rec)
    store2 = DHTStore(path, _verify)
    assert store2.get(key) == rec


def test_expire_sweep(tmp_path, identity):
    store = DHTStore(tmp_path / "s", _verify)
    key = node_record_key(identity.node_id)
    # короткий TTL, но в допустимых пределах (120–300 с)
    rec = _record(identity, ttl_ms=120_000)
    store.put(key, rec)
    assert store.get(key) is not None
    # принудительно "перематываем" время
    future = rec.expires_at + 1
    removed = store.expire_sweep(now_ms=future)
    assert removed == 1
    assert store.get(key) is None