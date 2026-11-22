from __future__ import annotations

import time

import pytest


from p2pnode.identity.node_id import Identity
from p2pnode.protocol.codec import decode_payload, encode_payload
from p2pnode.protocol.constants import (
    MSG_FIND_VALUE_REQUEST,
    MSG_FIND_VALUE_RESPONSE,
    MSG_STORE_REQUEST,
    MSG_STORE_RESPONSE,
)
from p2pnode.protocol.messages import (
    Contact,
    FindValueRequest,
    FindValueResponse,
    StoreRequest,
    StoreResponse,
)


@pytest.fixture()
def contact(tmp_path):
    ident = Identity.load_or_create(tmp_path)
    return Contact(
        node_id=ident.node_id,
        identity_algorithm=ident.algorithm,
        identity_public_key=ident.public_key,
        host="127.0.0.1",
        port=9000,
    )


def test_store_request_roundtrip(contact):
    key = b"\x01" * 32
    record = {
        "node_id": contact.node_id.hex(),
        "identity_public_key": contact.identity_public_key.hex(),
        "addresses": ["127.0.0.1:9000"],
        "sequence_number": 1,
        "issued_at": int(time.time() * 1000),
        "expires_at": int(time.time() * 1000) + 180_000,
        "signature": "aa" * 64,
    }
    msg = StoreRequest(sender=contact, key=key, record=record)
    raw = encode_payload(msg)
    got = decode_payload(MSG_STORE_REQUEST, raw)
    assert isinstance(got, StoreRequest)
    assert got.key == key
    assert got.record == record


def test_store_response_roundtrip(contact):
    msg = StoreResponse(
        responder=contact, key=b"\x02" * 32, stored=True, reason=""
    )
    raw = encode_payload(msg)
    got = decode_payload(MSG_STORE_RESPONSE, raw)
    assert isinstance(got, StoreResponse)
    assert got.stored is True


def test_find_value_request_roundtrip(contact):
    msg = FindValueRequest(sender=contact, key=b"\x03" * 32)
    raw = encode_payload(msg)
    got = decode_payload(MSG_FIND_VALUE_REQUEST, raw)
    assert isinstance(got, FindValueRequest)
    assert got.key == b"\x03" * 32


def test_find_value_response_null_record(contact):
    msg = FindValueResponse(
        responder=contact,
        key=b"\x04" * 32,
        record=None,
        contacts=(contact,),
    )
    raw = encode_payload(msg)
    got = decode_payload(MSG_FIND_VALUE_RESPONSE, raw)
    assert isinstance(got, FindValueResponse)
    assert got.record is None
    assert len(got.contacts) == 1
    assert got.contacts[0].node_id == contact.node_id


def test_find_value_response_with_record(contact):
    record = {
        "node_id": contact.node_id.hex(),
        "identity_public_key": contact.identity_public_key.hex(),
        "addresses": ["127.0.0.1:9000"],
        "sequence_number": 5,
        "issued_at": int(time.time() * 1000),
        "expires_at": int(time.time() * 1000) + 180_000,
        "signature": "bb" * 64,
    }
    msg = FindValueResponse(
        responder=contact,
        key=b"\x05" * 32,
        record=record,
        contacts=(),
    )
    raw = encode_payload(msg)
    got = decode_payload(MSG_FIND_VALUE_RESPONSE, raw)
    assert got.record == record