from __future__ import annotations

import logging
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from typing import TYPE_CHECKING

from ..protocol.messages import (
    Contact,
    FindValueResponse,
    StoreResponse,
)
from ..routing.contact import xor_distance
from .record import NodeRecord
from .record_validator import RecordValidationError, validate_record

if TYPE_CHECKING:
    from ..node.node import Node

log = logging.getLogger(__name__)

DEFAULT_ALPHA = 3
DEFAULT_R = 3


@dataclass(frozen=True)
class ValueResult:
    key: bytes
    record: NodeRecord | None
    closest_contacts: tuple[Contact, ...]
    success: bool
    rpc_count: int
    iterations: int
    timeouts: tuple[bytes, ...]
    duration_ms: int
    # FIX: журнал по итерациям (ТЗ §10.2)
    asked_per_iteration: tuple[tuple[bytes, ...], ...] = ()


@dataclass(frozen=True)
class StoreResult:
    key: bytes
    stored_at: tuple[Contact, ...]
    acked_count: int
    required: int
    success: bool
    duration_ms: int


def find_value(
    node: "Node",
    key: bytes,
    alpha: int | None = None,
) -> ValueResult:
    if len(key) != 32:
        raise ValueError("key must be 32 bytes")
    if alpha is None:
        alpha = getattr(node.config, "alpha", DEFAULT_ALPHA)
    if alpha <= 0:
        raise ValueError("alpha must be > 0")

    started = time.monotonic()

    local = node.store.get(key)
    if local is not None:
        log.info("find_value: local hit key=%s", key.hex()[:8])
        return ValueResult(
            key=key,
            record=local,
            closest_contacts=(),
            success=True,
            rpc_count=0,
            iterations=0,
            timeouts=(),
            duration_ms=int((time.monotonic() - started) * 1000),
            asked_per_iteration=(),
        )

    k = node.config.k_bucket_size
    initial = node.routing.find_closest(key, limit=k)
    shortlist: dict[bytes, Contact] = {c.node_id: c for c in initial}
    asked: set[bytes] = set()
    timeouts: list[bytes] = []
    rpc_count = 0
    iterations = 0
    found: NodeRecord | None = None
    # FIX: журнал по итерациям
    asked_per_iteration: list[tuple[bytes, ...]] = []

    target_int = int.from_bytes(key, "big")

    def _sorted_shortlist() -> list[Contact]:
        return sorted(
            shortlist.values(),
            key=lambda c: xor_distance(c.node_id, target_int),
        )

    while found is None:
        sorted_candidates = _sorted_shortlist()
        k_closest = sorted_candidates[:k]

        if k_closest and all(c.node_id in asked for c in k_closest):
            log.info(
                "find_value %s: stop, all closest asked", key.hex()[:8]
            )
            break

        to_ask = [
            c for c in sorted_candidates if c.node_id not in asked
        ][:alpha]

        if not to_ask:
            log.info(
                "find_value %s: stop, no unasked candidates", key.hex()[:8]
            )
            break

        iterations += 1
        # FIX: фиксируем итерацию
        asked_per_iteration.append(
            tuple(c.node_id for c in to_ask)
        )
        log.info(
            "find_value %s iter=%d asking %d",
            key.hex()[:8],
            iterations,
            len(to_ask),
        )

        with ThreadPoolExecutor(max_workers=len(to_ask)) as pool:
            futures = {
                pool.submit(node.find_value, c, key): c for c in to_ask
            }
            for fut in as_completed(futures):
                c = futures[fut]
                asked.add(c.node_id)
                rpc_count += 1

                try:
                    resp = fut.result()
                except Exception as exc:
                    log.warning(
                        "find_value rpc to %s failed: %s",
                        c.node_id.hex()[:8],
                        exc,
                    )
                    timeouts.append(c.node_id)
                    continue

                assert isinstance(resp, FindValueResponse)
                # FIX: проверяем, что responder — это тот,
                # кого мы спрашивали
                if resp.responder.node_id != c.node_id:
                    log.warning(
                        "find_value: responder mismatch: "
                        "expected %s, got %s",
                        c.node_id.hex()[:8],
                        resp.responder.node_id.hex()[:8],
                    )
                    timeouts.append(c.node_id)
                    continue

                shortlist.setdefault(
                    resp.responder.node_id, resp.responder
                )

                if resp.record is not None:
                    try:
                        rec = NodeRecord.from_dict(resp.record)
                        validate_record(rec, node.verify_record_signature)
                        log.info(
                            "find_value %s: FOUND record from %s",
                            key.hex()[:8],
                            resp.responder.node_id.hex()[:8],
                        )
                        found = rec
                        break
                    except (ValueError, RecordValidationError) as exc:
                        log.warning(
                            "find_value: invalid record from %s: %s",
                            resp.responder.node_id.hex()[:8],
                            exc,
                        )

                for nc in resp.contacts:
                    if nc.node_id == node.identity.node_id:
                        continue
                    shortlist.setdefault(nc.node_id, nc)

    duration_ms = int((time.monotonic() - started) * 1000)

    if found is not None:
        node.store.put(key, found)

    return ValueResult(
        key=key,
        record=found,
        closest_contacts=tuple(_sorted_shortlist()[:k]),
        success=found is not None,
        rpc_count=rpc_count,
        iterations=iterations,
        timeouts=tuple(timeouts),
        duration_ms=duration_ms,
        asked_per_iteration=tuple(asked_per_iteration),
    )


def put_record(
    node: "Node",
    key: bytes,
    record: NodeRecord,
    replication: int = DEFAULT_R,
) -> StoreResult:
    if len(key) != 32:
        raise ValueError("key must be 32 bytes")
    if replication <= 0:
        raise ValueError("replication must be > 0")

    started = time.monotonic()
    validate_record(record, node.verify_record_signature)

    candidates: list[Contact] = node.routing.find_closest(
        key, limit=replication
    )
    local_contact = node.local_contact()
    local_dist = xor_distance(local_contact.node_id, key)
    if all(xor_distance(c.node_id, key) >= local_dist for c in candidates):
        candidates = [local_contact] + candidates[: replication - 1]

    stored_at: list[Contact] = []
    acked = 0
    if node.store.put(key, record):
        stored_at.append(local_contact)
        acked += 1

    remote = [
        c for c in candidates if c.node_id != node.identity.node_id
    ][:replication]

    with ThreadPoolExecutor(max_workers=max(1, len(remote))) as pool:
        futures = {
            pool.submit(node.store_remote, c, key, record): c
            for c in remote
        }
        for fut in as_completed(futures):
            c = futures[fut]
            try:
                resp = fut.result()
            except Exception as exc:
                log.warning(
                    "STORE to %s failed: %s", c.node_id.hex()[:8], exc
                )
                continue
            assert isinstance(resp, StoreResponse)
            # FIX: проверяем, что responder — ожидаемый
            if resp.responder.node_id != c.node_id:
                log.warning(
                    "STORE responder mismatch: expected %s, got %s",
                    c.node_id.hex()[:8],
                    resp.responder.node_id.hex()[:8],
                )
                continue
            if resp.stored:
                stored_at.append(c)
                acked += 1

    # FIX: при replication=1 required=1, при R>=2 required=max(2,R-1)
    required = min(replication, max(2, replication - 1))
    return StoreResult(
        key=key,
        stored_at=tuple(stored_at),
        acked_count=acked,
        required=required,
        success=acked >= required,
        duration_ms=int((time.monotonic() - started) * 1000),
    )