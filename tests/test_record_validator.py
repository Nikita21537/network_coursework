from __future__ import annotations

import time

import pytest

from p2pnode.dht.record import NodeRecord
from p2pnode.dht.record_validator import (
    RecordValidationError,
    choose_newer,
    validate_record,
)
from p2pnode.identity.node_id import Identity


@pytest.fixture()
def identity(tmp_path):
    return Identity.load_or_create(tmp_path)


def _verify(pubkey: bytes, msg: bytes, sig: bytes) -> bool:
    return Identity.verify_with_key(pubkey, sig, msg)


def _build(identity, seq=1, ttl_ms=180_000, addresses=None):
    now = int(time.time() * 1000)
    body = NodeRecord(
        node_id=identity.node_id,
        identity_public_key=identity.public_key,
        addresses=tuple(addresses or ["127.0.0.1:9000"]),
        sequence_number=seq,
        issued_at=now,
        expires_at=now + ttl_ms,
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


def test_valid(identity):
    rec = _build(identity)
    validate_record(rec, _verify)


def test_bad_signature(identity):
    rec = _build(identity)
    bad = NodeRecord(
        node_id=rec.node_id,
        identity_public_key=rec.identity_public_key,
        addresses=rec.addresses,
        sequence_number=rec.sequence_number,
        issued_at=rec.issued_at,
        expires_at=rec.expires_at,
        signature=b"\xAA" * 64,
    )
    with pytest.raises(
        RecordValidationError, match="invalid signature"
    ):
        validate_record(bad, _verify)


def test_node_id_mismatch(identity, tmp_path):
    other = Identity.load_or_create(tmp_path / "other")
    rec = _build(identity)
    bad = NodeRecord(
        node_id=other.node_id,
        identity_public_key=rec.identity_public_key,
        addresses=rec.addresses,
        sequence_number=rec.sequence_number,
        issued_at=rec.issued_at,
        expires_at=rec.expires_at,
        signature=rec.signature,
    )
    with pytest.raises(
        RecordValidationError, match="does not match"
    ):
        validate_record(bad, _verify)


def test_expired(identity):
    now = int(time.time() * 1000)
    rec = _build(identity)
    body = NodeRecord(
        node_id=rec.node_id,
        identity_public_key=rec.identity_public_key,
        addresses=rec.addresses,
        sequence_number=rec.sequence_number,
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
        signature=identity.sign(body.canonical_body()),
    )
    with pytest.raises(RecordValidationError, match="expired"):
        validate_record(expired, _verify)


def test_ttl_too_long(identity):
    rec = _build(identity, ttl_ms=700_000)
    with pytest.raises(RecordValidationError, match="ttl exceeds"):
        validate_record(rec, _verify)


def test_bad_address(identity):
    rec = _build(identity, addresses=["no-port-here"])
    with pytest.raises(RecordValidationError, match="bad address"):
        validate_record(rec, _verify)


def test_choose_newer_incoming(identity):
    old = _build(identity, seq=1)
    new = _build(identity, seq=2)
    assert choose_newer(old, new) is new


def test_choose_newer_keeps_existing_on_rollback(identity):
    new = _build(identity, seq=2)
    old = _build(identity, seq=1)
    assert choose_newer(new, old) is None


def test_choose_newer_equal_seq_keeps_existing(identity):
    a = _build(identity, seq=1)
    b = _build(identity, seq=1)
    assert choose_newer(a, b) is None


# FIX B18: MAX_ADDRESSES
def test_too_many_addresses(identity):
    rec = _build(
        identity,
        addresses=[f"127.0.0.1:{9000+i}" for i in range(9)],
    )
    with pytest.raises(
        RecordValidationError, match="too many addresses"
    ):
        validate_record(rec, _verify)


# FIX B18: MAX_ADDRESS_LEN
def test_address_too_long(identity):
    rec = _build(
        identity,
        addresses=["h" * 256 + ":9000"],
    )
    with pytest.raises(
        RecordValidationError, match="address too long"
    ):
        validate_record(rec, _verify)


# FIX B19: issued_at в будущем
def test_issued_at_in_future(identity):
    now = int(time.time() * 1000)
    rec = _build(identity)
    body = NodeRecord(
        node_id=rec.node_id,
        identity_public_key=rec.identity_public_key,
        addresses=rec.addresses,
        sequence_number=rec.sequence_number,
        issued_at=now + 120_000,  # > SKEW_MS=60_000
        expires_at=now + 300_000,
        signature=b"\x00" * 64,
    )
    future = NodeRecord(
        node_id=body.node_id,
        identity_public_key=body.identity_public_key,
        addresses=body.addresses,
        sequence_number=body.sequence_number,
        issued_at=body.issued_at,
        expires_at=body.expires_at,
        signature=identity.sign(body.canonical_body()),
    )
    with pytest.raises(
        RecordValidationError, match="issued_at in the future"
    ):
        validate_record(future, _verify)


# FIX B20: signature wrong length
def test_signature_wrong_length(identity):
    rec = _build(identity)
    bad = NodeRecord(
        node_id=rec.node_id,
        identity_public_key=rec.identity_public_key,
        addresses=rec.addresses,
        sequence_number=rec.sequence_number,
        issued_at=rec.issued_at,
        expires_at=rec.expires_at,
        signature=b"\x00" * 63,  # не 64
    )
    with pytest.raises(
        RecordValidationError, match="signature must be 64"
    ):
        validate_record(bad, _verify)