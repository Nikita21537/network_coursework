from __future__ import annotations

import time
from types import SimpleNamespace

import pytest

from p2pnode.dht import iterative as it
from p2pnode.dht.record import NodeRecord
from p2pnode.identity.node_id import Identity
from p2pnode.protocol.messages import Contact, StoreResponse


@pytest.fixture()
def identity(tmp_path):
    return Identity.load_or_create(tmp_path)


def _contact(identity: Identity, port: int) -> Contact:
    return Contact(
        node_id=identity.node_id,
        identity_algorithm=identity.algorithm,
        identity_public_key=identity.public_key,
        host="127.0.0.1",
        port=port,
    )


def _record(identity: Identity, seq: int = 1) -> NodeRecord:
    now = int(time.time() * 1000)
    body = NodeRecord(
        node_id=identity.node_id,
        identity_public_key=identity.public_key,
        addresses=("127.0.0.1:9000",),
        sequence_number=seq,
        issued_at=now,
        expires_at=now + 180_000,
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


class _FakeStore:
    def __init__(self):
        self.data = {}

    def put(self, key, rec):
        self.data[key] = rec
        return True

    def get(self, key):
        return self.data.get(key)


class _FakeRouting:
    def __init__(self, contacts):
        self._contacts = contacts

    def find_closest(self, target, limit):
        return self._contacts[:limit]


def _node(tmp_path, contacts=()):
    ident = Identity.load_or_create(tmp_path / "n")
    node = SimpleNamespace(
        config=SimpleNamespace(k_bucket_size=3, replication_factor=3),
        identity=ident,
        routing=_FakeRouting(list(contacts)),
        store=_FakeStore(),
        verify_record_signature=lambda pk, msg, sig: Identity.verify_with_key(
            pk, sig, msg
        ),
    )
    node.local_contact = lambda: _contact(ident, 9000)
    return node


def test_put_record_local_only(tmp_path):
    node = _node(tmp_path)
    key = b"\x20" * 32
    rec = _record(node.identity)
    res = it.put_record(node, key, rec, replication=3)
    # локально + 0 remote → required=max(2, 2)=2 → success=False
    assert res.acked_count == 1
    assert res.required == 2
    assert res.success is False


def test_put_record_success_with_two_remote(tmp_path):
    node = _node(tmp_path)

    r1 = Identity.load_or_create(tmp_path / "r1")
    r2 = Identity.load_or_create(tmp_path / "r2")
    c1 = _contact(r1, 9001)
    c2 = _contact(r2, 9002)
    node.routing = _FakeRouting([c1, c2])

    def fake_store_remote(contact, key, rec):
        return StoreResponse(
            responder=contact, key=key, stored=True, reason=""
        )

    node.store_remote = fake_store_remote
    key = b"\x21" * 32
    rec = _record(node.identity)
    res = it.put_record(node, key, rec, replication=3)
    # локально + 2 remote = 3 acked
    assert res.acked_count == 3
    assert res.success is True


def test_put_record_one_remote_down(tmp_path):
    node = _node(tmp_path)

    r1 = Identity.load_or_create(tmp_path / "r1")
    r2 = Identity.load_or_create(tmp_path / "r2")
    c1 = _contact(r1, 9001)
    c2 = _contact(r2, 9002)
    node.routing = _FakeRouting([c1, c2])

    def fake_store_remote(contact, key, rec):
        if contact.node_id == r2.node_id:
            raise RuntimeError("simulated failure")
        return StoreResponse(
            responder=contact, key=key, stored=True, reason=""
        )

    node.store_remote = fake_store_remote
    key = b"\x22" * 32
    rec = _record(node.identity)
    res = it.put_record(node, key, rec, replication=3)
    # локально + 1 remote = 2 acked >= required=2 → success
    assert res.acked_count == 2
    assert res.success is True