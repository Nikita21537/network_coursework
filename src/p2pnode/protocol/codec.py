from __future__ import annotations

import json
from typing import Any

from .constants import (
    MSG_APP_ACK,
    MSG_APP_MESSAGE,
    MSG_ERROR,
    MSG_FIND_NODE_REQUEST,
    MSG_FIND_NODE_RESPONSE,
    MSG_FIND_VALUE_REQUEST,
    MSG_FIND_VALUE_RESPONSE,
    MSG_PING,
    MSG_PONG,
    MSG_STORE_REQUEST,
    MSG_STORE_RESPONSE,
    MSG_TUNNEL_ACK,
    MSG_TUNNEL_BUILD,
    MSG_TUNNEL_BUILD_FAIL,
    MSG_TUNNEL_BUILD_OK,
    MSG_TUNNEL_CLOSE,
    MSG_TUNNEL_DATA,
)
from .messages import (
    AppAck,
    AppMessage,
    Contact,
    ErrorMessage,
    FindNodeRequest,
    FindNodeResponse,
    FindValueRequest,
    FindValueResponse,
    Ping,
    Pong,
    StoreRequest,
    StoreResponse,
    TunnelAck,
    TunnelBuild,
    TunnelBuildFail,
    TunnelBuildOk,
    TunnelClose,
    TunnelData,
)

MAX_STRING_LEN = 4096
MAX_ARRAY_LEN = 256


class PayloadError(ValueError):
    """Ошибка декодирования payload."""


def _expect_dict(data: Any) -> dict[str, Any]:
    if not isinstance(data, dict):
        raise PayloadError("payload must be a JSON object")
    return data


def _get(
    data: dict[str, Any], key: str, expected_type: type
) -> Any:
    if key not in data:
        raise PayloadError(f"missing field: {key}")
    value = data[key]
    if not isinstance(value, expected_type):
        raise PayloadError(
            f"field {key} must be {expected_type.__name__}"
        )
    return value


def _check_string(value: str, name: str) -> str:
    if len(value) > MAX_STRING_LEN:
        raise PayloadError(
            f"field {name} exceeds {MAX_STRING_LEN} chars"
        )
    return value


def _decode_hex(
    value: str,
    name: str,
    expected_len: int | None = None,
) -> bytes:
    if len(value) > MAX_STRING_LEN:
        raise PayloadError(f"field {name} too long")
    try:
        raw = bytes.fromhex(value)
    except ValueError as exc:
        raise PayloadError(f"field {name} must be hex") from exc
    if expected_len is not None and len(raw) != expected_len:
        raise PayloadError(
            f"field {name} must be {expected_len} bytes, "
            f"got {len(raw)}"
        )
    return raw


def _decode_contact(data: Any) -> Contact:
    d = _expect_dict(data)
    node_id = _decode_hex(
        _check_string(_get(d, "node_id", str), "node_id"),
        "node_id",
        32,
    )
    identity_algorithm = _check_string(
        _get(d, "identity_algorithm", str),
        "identity_algorithm",
    )
    identity_public_key = _decode_hex(
        _check_string(
            _get(d, "identity_public_key", str),
            "identity_public_key",
        ),
        "identity_public_key",
        32,
    )
    host = _check_string(_get(d, "host", str), "host")
    port = _get(d, "port", int)
    try:
        return Contact(
            node_id=node_id,
            identity_algorithm=identity_algorithm,
            identity_public_key=identity_public_key,
            host=host,
            port=port,
        )
    except ValueError as exc:
        raise PayloadError(str(exc)) from exc


def _encode_contact(contact: Contact) -> dict[str, Any]:
    return {
        "node_id": contact.node_id.hex(),
        "identity_algorithm": contact.identity_algorithm,
        "identity_public_key": (
            contact.identity_public_key.hex()
        ),
        "host": contact.host,
        "port": contact.port,
    }


def _decode_contacts(data: Any) -> tuple[Contact, ...]:
    if not isinstance(data, list):
        raise PayloadError("contacts must be a list")
    if len(data) > MAX_ARRAY_LEN:
        raise PayloadError(
            f"contacts exceeds {MAX_ARRAY_LEN}"
        )
    return tuple(_decode_contact(item) for item in data)


def _encode_record_dict(record: dict) -> dict:
    if not isinstance(record, dict):
        raise PayloadError("record must be a dict")
    return record


def _decode_record_dict(data: Any) -> dict:
    if not isinstance(data, dict):
        raise PayloadError("record must be an object")
    return data


def encode_payload(message: object) -> bytes:
    if isinstance(message, Ping):
        body = {
            "sender": _encode_contact(message.sender),
            "timestamp_ms": message.timestamp_ms,
            "session_id": message.session_id.hex(),
            "message_id": message.message_id.hex(),
        }
    elif isinstance(message, Pong):
        body = {
            "responder": _encode_contact(message.responder),
            "ping_timestamp_ms": message.ping_timestamp_ms,
            "responder_timestamp_ms": (
                message.responder_timestamp_ms
            ),
        }
    elif isinstance(message, FindNodeRequest):
        body = {
            "sender": _encode_contact(message.sender),
            "target_node_id": (
                message.target_node_id.hex()
            ),
        }
    elif isinstance(message, FindNodeResponse):
        body = {
            "responder": _encode_contact(
                message.responder
            ),
            "target_node_id": (
                message.target_node_id.hex()
            ),
            "contacts": [
                _encode_contact(c)
                for c in message.contacts
            ],
        }
    elif isinstance(message, StoreRequest):
        body = {
            "sender": _encode_contact(message.sender),
            "key": message.key.hex(),
            "record": _encode_record_dict(message.record),
        }
    elif isinstance(message, StoreResponse):
        body = {
            "responder": _encode_contact(
                message.responder
            ),
            "key": message.key.hex(),
            "stored": message.stored,
            "reason": message.reason,
        }
    elif isinstance(message, FindValueRequest):
        body = {
            "sender": _encode_contact(message.sender),
            "key": message.key.hex(),
        }
    elif isinstance(message, FindValueResponse):
        body = {
            "responder": _encode_contact(
                message.responder
            ),
            "key": message.key.hex(),
            "record": message.record,
            "contacts": [
                _encode_contact(c)
                for c in message.contacts
            ],
        }
    elif isinstance(message, TunnelBuild):
        body = {
            "sender": _encode_contact(message.sender),
            "tunnel_id": message.tunnel_id.hex(),
            "route": [
                _encode_contact(c)
                for c in message.route
            ],
            "max_hops": message.max_hops,
            "ttl_ms": message.ttl_ms,
        }
        # FIX: originator (если задан)
        if message.originator is not None:
            body["originator"] = _encode_contact(
                message.originator
            )
    elif isinstance(message, TunnelBuildOk):
        body = {
            "responder": _encode_contact(
                message.responder
            ),
            "tunnel_id": message.tunnel_id.hex(),
            "hop_index": message.hop_index,
            "accepted": message.accepted,
        }
    elif isinstance(message, TunnelBuildFail):
        body = {
            "responder": _encode_contact(
                message.responder
            ),
            "tunnel_id": message.tunnel_id.hex(),
            "hop_index": message.hop_index,
            "reason": message.reason,
        }
    elif isinstance(message, TunnelData):
        body = {
            "sender": _encode_contact(message.sender),
            "tunnel_id": message.tunnel_id.hex(),
            "hop_index": message.hop_index,
            "payload": message.payload.hex(),
            "seq": message.seq,
            "e2e_session_id": (
                message.e2e_session_id.hex()
            ),
            # FIX: reverse
            "reverse": message.reverse,
        }
    elif isinstance(message, TunnelAck):
        body = {
            "responder": _encode_contact(
                message.responder
            ),
            "tunnel_id": message.tunnel_id.hex(),
            "seq": message.seq,
            "delivered": message.delivered,
        }
    elif isinstance(message, TunnelClose):
        body = {
            "sender": _encode_contact(message.sender),
            "tunnel_id": message.tunnel_id.hex(),
            "reason": message.reason,
        }
    elif isinstance(message, AppMessage):
        body = {
            "sender": _encode_contact(message.sender),
            "receiver": _encode_contact(
                message.receiver
            ),
            "message_id": message.message_id.hex(),
            "timestamp_ms": message.timestamp_ms,
            "payload": message.payload.hex(),
        }
    elif isinstance(message, AppAck):
        body = {
            "responder": _encode_contact(
                message.responder
            ),
            "message_id": message.message_id.hex(),
            "delivered": message.delivered,
        }
    elif isinstance(message, ErrorMessage):
        body = {
            "code": message.code,
            "message": message.message,
        }
    else:
        raise PayloadError(
            f"unsupported message type: "
            f"{type(message).__name__}"
        )
    return json.dumps(
        body, separators=(",", ":"), sort_keys=True
    ).encode("utf-8")


def decode_payload(msg_type: int, payload: bytes) -> object:
    if not payload:
        raise PayloadError("empty payload")
    try:
        data = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise PayloadError("invalid JSON payload") from exc
    d = _expect_dict(data)

    if msg_type == MSG_PING:
        sender = _decode_contact(_get(d, "sender", dict))
        timestamp_ms = _get(d, "timestamp_ms", int)
        session_id = _decode_hex(
            _get(d, "session_id", str),
            "session_id",
            16,
        )
        message_id = _decode_hex(
            _get(d, "message_id", str),
            "message_id",
            16,
        )
        return Ping(
            sender=sender,
            timestamp_ms=timestamp_ms,
            session_id=session_id,
            message_id=message_id,
        )

    if msg_type == MSG_PONG:
        responder = _decode_contact(
            _get(d, "responder", dict)
        )
        ping_ts = _get(d, "ping_timestamp_ms", int)
        resp_ts = _get(
            d, "responder_timestamp_ms", int
        )
        return Pong(
            responder=responder,
            ping_timestamp_ms=ping_ts,
            responder_timestamp_ms=resp_ts,
        )

    if msg_type == MSG_FIND_NODE_REQUEST:
        sender = _decode_contact(_get(d, "sender", dict))
        target = _decode_hex(
            _check_string(
                _get(d, "target_node_id", str),
                "target_node_id",
            ),
            "target_node_id",
            32,
        )
        return FindNodeRequest(
            sender=sender, target_node_id=target
        )

    if msg_type == MSG_FIND_NODE_RESPONSE:
        responder = _decode_contact(
            _get(d, "responder", dict)
        )
        target = _decode_hex(
            _check_string(
                _get(d, "target_node_id", str),
                "target_node_id",
            ),
            "target_node_id",
            32,
        )
        contacts = _decode_contacts(
            _get(d, "contacts", list)
        )
        return FindNodeResponse(
            responder=responder,
            target_node_id=target,
            contacts=contacts,
        )

    if msg_type == MSG_STORE_REQUEST:
        sender = _decode_contact(_get(d, "sender", dict))
        key = _decode_hex(
            _check_string(_get(d, "key", str), "key"),
            "key",
            32,
        )
        rec = _decode_record_dict(
            _get(d, "record", dict)
        )
        return StoreRequest(
            sender=sender, key=key, record=rec
        )

    if msg_type == MSG_STORE_RESPONSE:
        responder = _decode_contact(
            _get(d, "responder", dict)
        )
        key = _decode_hex(
            _check_string(_get(d, "key", str), "key"),
            "key",
            32,
        )
        stored = _get(d, "stored", bool)
        reason = d.get("reason", "")
        if not isinstance(reason, str):
            raise PayloadError(
                "field reason must be str"
            )
        reason = _check_string(reason, "reason")
        return StoreResponse(
            responder=responder,
            key=key,
            stored=stored,
            reason=reason,
        )

    if msg_type == MSG_FIND_VALUE_REQUEST:
        sender = _decode_contact(_get(d, "sender", dict))
        key = _decode_hex(
            _check_string(_get(d, "key", str), "key"),
            "key",
            32,
        )
        return FindValueRequest(sender=sender, key=key)

    if msg_type == MSG_FIND_VALUE_RESPONSE:
        responder = _decode_contact(
            _get(d, "responder", dict)
        )
        key = _decode_hex(
            _check_string(_get(d, "key", str), "key"),
            "key",
            32,
        )
        record = d.get("record")
        if record is not None and not isinstance(
            record, dict
        ):
            raise PayloadError(
                "record must be an object or null"
            )
        contacts = _decode_contacts(
            _get(d, "contacts", list)
        )
        return FindValueResponse(
            responder=responder,
            key=key,
            record=record,
            contacts=contacts,
        )

    if msg_type == MSG_TUNNEL_BUILD:
        sender = _decode_contact(_get(d, "sender", dict))
        tunnel_id = _decode_hex(
            _check_string(
                _get(d, "tunnel_id", str),
                "tunnel_id",
            ),
            "tunnel_id",
            16,
        )
        route_raw = _get(d, "route", list)
        if not isinstance(route_raw, list):
            raise PayloadError(
                "route must be a list"
            )
        if len(route_raw) > MAX_ARRAY_LEN:
            raise PayloadError(
                f"route exceeds {MAX_ARRAY_LEN}"
            )
        route = tuple(
            _decode_contact(item)
            for item in route_raw
        )
        max_hops = _get(d, "max_hops", int)
        ttl_ms = _get(d, "ttl_ms", int)
        # FIX: originator (опционально)
        originator_raw = d.get("originator")
        if originator_raw is not None:
            originator = _decode_contact(
                originator_raw
            )
        else:
            originator = None
        return TunnelBuild(
            sender=sender,
            tunnel_id=tunnel_id,
            route=route,
            max_hops=max_hops,
            ttl_ms=ttl_ms,
            originator=originator,
        )

    if msg_type == MSG_TUNNEL_BUILD_OK:
        responder = _decode_contact(
            _get(d, "responder", dict)
        )
        tunnel_id = _decode_hex(
            _check_string(
                _get(d, "tunnel_id", str),
                "tunnel_id",
            ),
            "tunnel_id",
            16,
        )
        hop_index = _get(d, "hop_index", int)
        accepted = _get(d, "accepted", bool)
        return TunnelBuildOk(
            responder=responder,
            tunnel_id=tunnel_id,
            hop_index=hop_index,
            accepted=accepted,
        )

    if msg_type == MSG_TUNNEL_BUILD_FAIL:
        responder = _decode_contact(
            _get(d, "responder", dict)
        )
        tunnel_id = _decode_hex(
            _check_string(
                _get(d, "tunnel_id", str),
                "tunnel_id",
            ),
            "tunnel_id",
            16,
        )
        hop_index = _get(d, "hop_index", int)
        reason = _check_string(
            _get(d, "reason", str), "reason"
        )
        return TunnelBuildFail(
            responder=responder,
            tunnel_id=tunnel_id,
            hop_index=hop_index,
            reason=reason,
        )

    if msg_type == MSG_TUNNEL_DATA:
        sender = _decode_contact(_get(d, "sender", dict))
        tunnel_id = _decode_hex(
            _check_string(
                _get(d, "tunnel_id", str),
                "tunnel_id",
            ),
            "tunnel_id",
            16,
        )
        hop_index = _get(d, "hop_index", int)
        payload = _decode_hex(
            _check_string(
                _get(d, "payload", str), "payload"
            ),
            "payload",
        )
        seq = _get(d, "seq", int)
        e2e_session_id = _decode_hex(
            _check_string(
                _get(d, "e2e_session_id", str),
                "e2e_session_id",
            ),
            "e2e_session_id",
            16,
        )
        # FIX: reverse (default False для
        # обратной совместимости)
        reverse_raw = d.get("reverse", False)
        if not isinstance(reverse_raw, bool):
            raise PayloadError(
                "field reverse must be bool"
            )
        return TunnelData(
            sender=sender,
            tunnel_id=tunnel_id,
            hop_index=hop_index,
            payload=payload,
            seq=seq,
            e2e_session_id=e2e_session_id,
            reverse=reverse_raw,
        )

    if msg_type == MSG_TUNNEL_ACK:
        responder = _decode_contact(
            _get(d, "responder", dict)
        )
        tunnel_id = _decode_hex(
            _check_string(
                _get(d, "tunnel_id", str),
                "tunnel_id",
            ),
            "tunnel_id",
            16,
        )
        seq = _get(d, "seq", int)
        delivered = _get(d, "delivered", bool)
        return TunnelAck(
            responder=responder,
            tunnel_id=tunnel_id,
            seq=seq,
            delivered=delivered,
        )

    if msg_type == MSG_TUNNEL_CLOSE:
        sender = _decode_contact(_get(d, "sender", dict))
        tunnel_id = _decode_hex(
            _check_string(
                _get(d, "tunnel_id", str),
                "tunnel_id",
            ),
            "tunnel_id",
            16,
        )
        reason = d.get("reason", "")
        if not isinstance(reason, str):
            raise PayloadError(
                "field reason must be str"
            )
        reason = _check_string(reason, "reason")
        return TunnelClose(
            sender=sender,
            tunnel_id=tunnel_id,
            reason=reason,
        )

    if msg_type == MSG_APP_MESSAGE:
        sender = _decode_contact(_get(d, "sender", dict))
        receiver = _decode_contact(
            _get(d, "receiver", dict)
        )
        message_id = _decode_hex(
            _check_string(
                _get(d, "message_id", str),
                "message_id",
            ),
            "message_id",
            16,
        )
        timestamp_ms = _get(d, "timestamp_ms", int)
        payload = _decode_hex(
            _check_string(
                _get(d, "payload", str), "payload"
            ),
            "payload",
        )
        return AppMessage(
            sender=sender,
            receiver=receiver,
            message_id=message_id,
            timestamp_ms=timestamp_ms,
            payload=payload,
        )

    if msg_type == MSG_APP_ACK:
        responder = _decode_contact(
            _get(d, "responder", dict)
        )
        message_id = _decode_hex(
            _check_string(
                _get(d, "message_id", str),
                "message_id",
            ),
            "message_id",
            16,
        )
        delivered = _get(d, "delivered", bool)
        return AppAck(
            responder=responder,
            message_id=message_id,
            delivered=delivered,
        )

    if msg_type == MSG_ERROR:
        code = _check_string(
            _get(d, "code", str), "code"
        )
        message = _check_string(
            _get(d, "message", str), "message"
        )
        return ErrorMessage(code=code, message=message)

    raise PayloadError(
        f"unsupported message type: {msg_type}"
    )