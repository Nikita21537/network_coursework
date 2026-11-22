from __future__ import annotations

import time
from types import SimpleNamespace

import pytest

from p2pnode.dht import iterative as it
from p2pnode.dht.record import NodeRecord
from p2pnode.identity.node_id import Identity
from p2pnode.protocol.messages import (
    Contact,
    FindValueResponse,
)


@pytest.fixture()
def identity(tmp_path):
    return Identity.load_or_create(tmp_path)


def _contact(identity: Identity, port: int = 9000) -> Contact:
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
        self.puts = []

    def get(self, key):
        return self.data.get(key)

    def put(self, key, rec):
        self.puts.append((key, rec))
        self.data[key] = rec
        return True


class _FakeRouting:
    def __init__(self, contacts):
        self._contacts = contacts

    def find_closest(self, target, limit):
        return self._contacts[:limit]


def _make_node(tmp_path):
    ident = Identity.load_or_create(tmp_path / "n")
    store = _FakeStore()
    node = SimpleNamespace(
        config=SimpleNamespace(k_bucket_size=3),
        identity=ident,
        routing=_FakeRouting([]),
        store=store,
        verify_record_signature=lambda pk, msg, sig: Identity.verify_with_key(
            pk, sig, msg
        ),
    )
    return node


def test_local_hit_no_rpc(tmp_path):
    node = _make_node(tmp_path)
    key = b"\x10" * 32
    rec = _record(node.identity)
    node.store.data[key] = rec

    res = it.find_value(node, key)
    assert res.success
    assert res.rpc_count == 0
    assert res.iterations == 0
    assert res.record == rec


def test_remote_hit_via_single_rpc(tmp_path):
    node = _make_node(tmp_path)
    key = b"\x11" * 32
    rec = _record(node.identity)

    remote_id = Identity.load_or_create(tmp_path / "r")
    remote_contact = _contact(remote_id, 9001)
    node.routing = _FakeRouting([remote_contact])

    def fake_find_value(contact, k):
        return FindValueResponse(
            responder=contact, key=k, record=rec.to_dict(), contacts=()
        )

    node.find_value = fake_find_value
    res = it.find_value(node, key)
    assert res.success
    assert res.record == rec
    assert res.rpc_count == 1
    # результат закэширован
    assert node.store.data.get(key) == rec


def test_miss_returns_contacts(tmp_path):
    node = _make_node(tmp_path)
    key = b"\x12" * 32

    other_id = Identity.load_or_create(tmp_path / "o")
    remote_contact = _contact(other_id, 9002)
    node.routing = _FakeRouting([remote_contact])

    def fake_find_value(contact, k):
        return FindValueResponse(
            responder=contact, key=k, record=None, contacts=()
        )

    node.find_value = fake_find_value
    res = it.find_value(node, key)
    assert not res.success
    assert res.record is None
    assert res.rpc_count >= 1