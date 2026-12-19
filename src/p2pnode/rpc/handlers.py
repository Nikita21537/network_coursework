from __future__ import annotations

import logging
import time

from ..dht.record import NodeRecord
from ..dht.record_validator import (
    RecordValidationError,
    validate_record,
)
from ..protocol.messages import (
    AppAck,
    AppMessage,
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
    TunnelClose,
    TunnelData,
)

log = logging.getLogger(__name__)


class PingHandler:
    def __init__(self, node) -> None:  # noqa: ANN001
        self._node = node

    def __call__(self, message: object) -> Pong:
        assert isinstance(message, Ping)
        log.info(
            "PING from %s:%d node=%s",
            message.sender.host,
            message.sender.port,
            message.sender.node_id.hex()[:8],
        )
        try:
            result = self._node.routing.add_or_update(
                message.sender,
                ping_lru=self._node._ping_lru,
            )
            log.info(
                "routing add_or_update from PING: "
                "added=%s updated=%s rejected_self=%s "
                "rejected_full_alive=%s bucket=%d",
                result.added,
                result.updated,
                result.rejected_self,
                result.rejected_full_alive,
                result.bucket_index,
            )
        except Exception:  # noqa: BLE001
            log.exception(
                "routing add_or_update failed; continuing"
            )

        return Pong(
            responder=self._node.local_contact(),
            ping_timestamp_ms=message.timestamp_ms,
            responder_timestamp_ms=int(
                time.time() * 1000
            ),
        )


class FindNodeHandler:
    def __init__(self, node) -> None:  # noqa: ANN001
        self._node = node

    def __call__(
        self, message: object
    ) -> FindNodeResponse:
        assert isinstance(message, FindNodeRequest)
        log.info(
            "FIND_NODE target=%s from %s:%d",
            message.target_node_id.hex()[:8],
            message.sender.host,
            message.sender.port,
        )
        try:
            result = self._node.routing.add_or_update(
                message.sender,
                ping_lru=self._node._ping_lru,
            )
            log.info(
                "routing add_or_update from FIND_NODE: "
                "added=%s updated=%s rejected_self=%s "
                "rejected_full_alive=%s bucket=%d",
                result.added,
                result.updated,
                result.rejected_self,
                result.rejected_full_alive,
                result.bucket_index,
            )
        except Exception:  # noqa: BLE001
            log.exception(
                "routing add_or_update failed; continuing"
            )

        k = self._node.config.k_bucket_size
        contacts = self._node.routing.find_closest(
            message.target_node_id, limit=k
        )
        log.info(
            "FIND_NODE response: target=%s contacts=%d",
            message.target_node_id.hex()[:8],
            len(contacts),
        )
        return FindNodeResponse(
            responder=self._node.local_contact(),
            target_node_id=message.target_node_id,
            contacts=tuple(contacts),
        )


class StoreHandler:
    def __init__(self, node) -> None:  # noqa: ANN001
        self._node = node

    def __call__(
        self, message: object
    ) -> StoreResponse:
        assert isinstance(message, StoreRequest)
        try:
            result = self._node.routing.add_or_update(
                message.sender,
                ping_lru=self._node._ping_lru,
            )
            log.info(
                "routing add_or_update from STORE: "
                "added=%s updated=%s bucket=%d",
                result.added,
                result.updated,
                result.bucket_index,
            )
        except Exception:  # noqa: BLE001
            log.exception(
                "routing add_or_update failed in STORE"
            )

        try:
            rec = NodeRecord.from_dict(message.record)
            validate_record(
                rec, self._node.verify_record_signature
            )
        except (ValueError, RecordValidationError) as exc:
            log.info(
                "STORE rejected key=%s from %s: %s",
                message.key.hex()[:8],
                message.sender.node_id.hex()[:8],
                exc,
            )
            return StoreResponse(
                responder=self._node.local_contact(),
                key=message.key,
                stored=False,
                reason=str(exc),
            )

        from ..identity.node_id import node_record_key

        expected_key = node_record_key(rec.node_id)
        if message.key != expected_key:
            log.info(
                "STORE rejected key=%s: key does not match "
                "node_record_key(record.node_id)=%s",
                message.key.hex()[:8],
                expected_key.hex()[:8],
            )
            return StoreResponse(
                responder=self._node.local_contact(),
                key=message.key,
                stored=False,
                reason="key-mismatch",
            )

        stored = self._node.store.put(
            message.key, rec
        )
        log.info(
            "STORE key=%s from %s stored=%s",
            message.key.hex()[:8],
            message.sender.node_id.hex()[:8],
            stored,
        )
        return StoreResponse(
            responder=self._node.local_contact(),
            key=message.key,
            stored=stored,
            reason="" if stored else "rollback-or-duplicate",
        )


class FindValueHandler:
    def __init__(self, node) -> None:  # noqa: ANN001
        self._node = node

    def __call__(
        self, message: object
    ) -> FindValueResponse:
        assert isinstance(message, FindValueRequest)
        try:
            self._node.routing.add_or_update(
                message.sender,
                ping_lru=self._node._ping_lru,
            )
        except Exception:  # noqa: BLE001
            log.exception(
                "routing add_or_update failed in FIND_VALUE"
            )

        rec = self._node.store.get(message.key)
        if rec is not None:
            log.info(
                "FIND_VALUE key=%s hit local",
                message.key.hex()[:8],
            )
            return FindValueResponse(
                responder=self._node.local_contact(),
                key=message.key,
                record=rec.to_dict(),
                contacts=(),
            )

        k = self._node.config.k_bucket_size
        contacts = self._node.routing.find_closest(
            message.key, limit=k
        )
        log.info(
            "FIND_VALUE key=%s miss, returning %d contacts",
            message.key.hex()[:8],
            len(contacts),
        )
        return FindValueResponse(
            responder=self._node.local_contact(),
            key=message.key,
            record=None,
            contacts=tuple(contacts),
        )


# ------------------------------------------------------------------
# Этап 5: туннели
# ------------------------------------------------------------------

class TunnelBuildHandler:
    def __init__(self, node) -> None:  # noqa: ANN001
        self._node = node

    def __call__(self, message: object):
        assert isinstance(message, TunnelBuild)
        return self._node.tunnel_manager.on_build(
            message
        )


class TunnelDataHandler:
    def __init__(self, node) -> None:  # noqa: ANN001
        self._node = node

    def __call__(self, message: object):
        assert isinstance(message, TunnelData)
        return self._node.tunnel_manager.on_data(
            message
        )


class TunnelAckHandler:
    def __init__(self, node) -> None:  # noqa: ANN001
        self._node = node

    def __call__(self, message: object) -> None:
        assert isinstance(message, TunnelAck)
        self._node.tunnel_manager.on_ack(message)
        return None


class TunnelCloseHandler:
    def __init__(self, node) -> None:  # noqa: ANN001
        self._node = node

    def __call__(self, message: object) -> None:
        assert isinstance(message, TunnelClose)
        self._node.tunnel_manager.on_close(message)
        return None


# ------------------------------------------------------------------
# Этап 6: прикладной слой
# ------------------------------------------------------------------

class AppMessageHandler:
    def __init__(self, node) -> None:  # noqa: ANN001
        self._node = node

    def __call__(self, message: object) -> AppAck:
        assert isinstance(message, AppMessage)
        return self._node.app_service.on_message(
            message
        )


class AppAckHandler:
    def __init__(self, node) -> None:  # noqa: ANN001
        self._node = node

    def __call__(self, message: object) -> None:
        assert isinstance(message, AppAck)
        # FIX: APP_ACK обрабатывается в AppService.on_ack
        self._node.app_service.on_ack(message)
        return None