from __future__ import annotations

import logging
import time

from .record import NodeRecord
from ..identity.node_id import compute_node_id

log = logging.getLogger(__name__)

MAX_ADDRESSES = 8
MAX_ADDRESS_LEN = 255
MAX_TTL_MS = 600_000
SKEW_MS = 60_000


class RecordValidationError(ValueError):
    pass


def _validate_address(addr: str) -> None:
    if len(addr) > MAX_ADDRESS_LEN:
        raise RecordValidationError("address too long")
    if addr.count(":") < 1:
        raise RecordValidationError(f"bad address format: {addr!r}")
    host, _, port_s = addr.rpartition(":")
    if not host or not port_s.isdigit():
        raise RecordValidationError(f"bad address format: {addr!r}")
    port = int(port_s)
    if not (0 < port < 65536):
        raise RecordValidationError(f"port out of range: {port}")


def validate_record(
    record: NodeRecord,
    verify_signature,
    now_ms: int | None = None,
) -> None:

    now = now_ms if now_ms is not None else int(time.time() * 1000)

    derived = compute_node_id(record.identity_public_key)
    if derived != record.node_id:
        raise RecordValidationError("node_id does not match public key")

    if len(record.addresses) > MAX_ADDRESSES:
        raise RecordValidationError("too many addresses")
    for addr in record.addresses:
        _validate_address(addr)

    if record.issued_at > now + SKEW_MS:
        raise RecordValidationError("issued_at in the future")
    if record.expires_at <= now:
        raise RecordValidationError("record expired")
    if record.expires_at - record.issued_at > MAX_TTL_MS:
        raise RecordValidationError("ttl exceeds max")

    if len(record.signature) != 64:
        raise RecordValidationError("signature must be 64 bytes")
    if not verify_signature(
        record.identity_public_key,
        record.canonical_body(),
        record.signature,
    ):
        raise RecordValidationError("invalid signature")


def choose_newer(
    existing: NodeRecord | None, incoming: NodeRecord
) -> NodeRecord | None:

    if existing is None:
        return incoming
    if incoming.sequence_number > existing.sequence_number:
        return incoming
    if incoming.sequence_number == existing.sequence_number:
        return None
    log.info(
        "rollback attempt rejected: incoming seq=%d < existing seq=%d",
        incoming.sequence_number,
        existing.sequence_number,
    )
    return None