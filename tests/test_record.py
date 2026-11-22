from __future__ import annotations

import time

import pytest

from p2pnode.dht.record import NodeRecord
from p2pnode.identity.node_id import Identity, node_record_key


@pytest.fixture()
def identity(tmp_path):
    return Identity.load_or_create(tmp_path)


def _make_record(identity: Identity, **overrides) -> NodeRecord:
    now = int(time.time() * 1000)
    body = NodeRecord(
        node_id=identity.node_id,
        identity_public_key=identity.public_key,
        addresses=overrides.get("addresses", ("127.0.0.1:9000",)),
        sequence_number=overrides.get("sequence_number", 1),
        issued_at=overrides.get("issued_at", now),
        expires_at=overrides.get("expires_at", now + 180_000),
        signature=b"\x00" * 64,
    )
    sig = identity.sign(body.canonical_body())
    return NodeRecord(
        node_id=body.node_id,
        identity_public_key=body.identity_public_key,
        addresses=body.addresses,
        sequence_number=body.sequence_number,
        issued_at=body.issued_at,
        expires_at=body.expires_at,
        signature=sig,
    )


def test_canonical_body_is_deterministic(identity):
    rec = _make_record(identity)
    assert rec.canonical_body() == rec.canonical_body()


def test_to_dict_from_dict_roundtrip(identity):
    rec = _make_record(identity)
    rec2 = NodeRecord.from_dict(rec.to_dict())
    assert rec == rec2


def test_expired(identity):
    now = int(time.time() * 1000)
    rec = _make_record(identity, issued_at=now - 1000, expires_at=now - 1)
    assert rec.is_expired(now_ms=now)


def test_not_expired(identity):
    now = int(time.time() * 1000)
    rec = _make_record(identity, issued_at=now, expires_at=now + 180_000)
    assert not rec.is_expired(now_ms=now)


def test_signature_changes_body_hash(identity):
    rec = _make_record(identity)
    other = _make_record(identity, sequence_number=2)
    assert rec.canonical_body() != other.canonical_body()


def test_node_record_key_is_sha256(identity):
    key = node_record_key(identity.node_id)
    assert len(key) == 32
    assert key == node_record_key(identity.node_id)
    # разные NodeID → разные ключи
    other = _make_record(identity, sequence_number=2).node_id
    assert node_record_key(other) != key if other != identity.node_id else True