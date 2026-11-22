from __future__ import annotations

import logging
import secrets
import socket
import threading
import time

from ..config import Config
from ..dht.iterative import (
    StoreResult,
    ValueResult,
    find_value as dht_find_value,
    put_record as dht_put_record,
)
from ..dht.record import NodeRecord
from ..dht.store import DHTStore
from ..identity.node_id import Identity, node_record_key
from ..protocol.constants import (
    ALLOWED_TYPES,
    MSG_FIND_NODE_REQUEST,
    MSG_FIND_VALUE_REQUEST,
    MSG_FIND_VALUE_RESPONSE,
    MSG_PING,
    MSG_STORE_REQUEST,
    MSG_STORE_RESPONSE,
)
from ..protocol.messages import (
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
)
from ..routing.table import RoutingTable
from ..rpc.dispatcher import Dispatcher, default_dispatcher
from ..transport.connection import Connection
from ..transport.framing import Frame, FrameDecoder, ProtocolError
from ..transport.server import TCPServer

log = logging.getLogger(__name__)


class RpcError(Exception):
    pass


_PROTOCOL_VIOLATIONS = frozenset(
    {
        "TRUNCATED_FRAME",
        "BAD_VERSION",
        "BAD_TYPE",
        "BAD_LENGTH",
        "BAD_PAYLOAD",
        "BAD_FLAGS",
    }
)


class Node:
    def __init__(self, config: Config) -> None:
        self.config = config
        self.identity = Identity.load_or_create(config.node_state_dir)
        self.routing = RoutingTable(
            local_node_id=self.identity.node_id,
            k_bucket_size=config.k_bucket_size,
        )
        self.store = DHTStore(
            config.node_state_dir, self.verify_record_signature
        )
        self.dispatcher: Dispatcher = default_dispatcher(self)
        self.server = TCPServer(
            host=config.listen_host,
            port=config.listen_port,
            protocol_version=config.protocol_version,
            max_frame_payload=config.max_frame_payload,
            allowed_types=set(ALLOWED_TYPES),
            on_connection=self._on_connection,
            read_timeout_ms=config.read_timeout_ms,
        )
        self._serving = threading.Event()
        self._stop_event = threading.Event()
        self._seq_lock = threading.Lock()
        self._sequence_counter = 0
        self._republish_thread: threading.Thread | None = None
        self._store_sweep_thread: threading.Thread | None = None

    # ------------------------------------------------------------------
    # lifecycle
    # ------------------------------------------------------------------

    def start(self) -> None:
        self.server.start()
        self._start_background_threads()
        log.info(
            "node started id=%s listen=%s:%d",
            self.identity.short_id,
            self.config.listen_host,
            self.config.listen_port,
        )

    def serve_forever(self) -> None:
        self._serving.wait()

    def stop(self) -> None:
        log.info("stopping node %s", self.identity.short_id)
        self._stop_event.set()
        for t in (self._republish_thread, self._store_sweep_thread):
            if t is not None and t.is_alive():
                t.join(timeout=2.0)
        self.server.stop()
        self._serving.set()
        log.info("node stopped")

    def _start_background_threads(self) -> None:
        if (
            self._republish_thread is None
            or not self._republish_thread.is_alive()
        ):
            self._republish_thread = threading.Thread(
                target=self._republish_loop,
                name=f"republish-{self.identity.short_id}",
                daemon=True,
            )
            self._republish_thread.start()

        if (
            self._store_sweep_thread is None
            or not self._store_sweep_thread.is_alive()
        ):
            self._store_sweep_thread = threading.Thread(
                target=self._store_sweep_loop,
                name=f"store-sweep-{self.identity.short_id}",
                daemon=True,
            )
            self._store_sweep_thread.start()

    # ------------------------------------------------------------------
    # local contact
    # ------------------------------------------------------------------

    def local_contact(self) -> Contact:
        host = self.config.listen_host
        if host in ("0.0.0.0", "::"):
            host = "127.0.0.1"
        return Contact(
            node_id=self.identity.node_id,
            identity_algorithm=self.identity.algorithm,
            identity_public_key=self.identity.public_key,
            host=host,
            port=self.config.listen_port,
        )

    # ------------------------------------------------------------------
    # signing / record building (этап 3)
    # ------------------------------------------------------------------

    def _next_sequence(self) -> int:
        with self._seq_lock:
            self._sequence_counter += 1
            return self._sequence_counter

    def verify_record_signature(
        self, public_key: bytes, message: bytes, signature: bytes
    ) -> bool:

        return Identity.verify_with_key(public_key, signature, message)

    def build_signed_record(self) -> NodeRecord:
        now = int(time.time() * 1000)
        ttl_ms = self.config.record_ttl_ms
        body = NodeRecord(
            node_id=self.identity.node_id,
            identity_public_key=self.identity.public_key,
            addresses=(
                f"{self.config.listen_host}:{self.config.listen_port}",
            ),
            sequence_number=self._next_sequence(),
            issued_at=now,
            expires_at=now + ttl_ms,
            signature=b"\x00" * 64,  # временное значение для canonical_body
        )
        sig = self.identity.sign(body.canonical_body())
        return NodeRecord(
            node_id=body.node_id,
            identity_public_key=body.identity_public_key,
            addresses=body.addresses,
            sequence_number=body.sequence_number,
            issued_at=body.issued_at,
            expires_at=body.expires_at,
            signature=sig,
        )

    # ------------------------------------------------------------------
    # RPC
    # ------------------------------------------------------------------

    def _rpc(
        self,
        contact: Contact,
        request_type: int,
        message: object,
        response_type: int,
        timeout_ms: int | None = None,
    ) -> object:

        actual_type = self._message_type(message)
        if actual_type != request_type:
            raise RpcError(
                f"message class maps to type 0x{actual_type:02X}, "
                f"but caller passed 0x{request_type:02X}"
            )
        response = self.send_request(contact, message, timeout_ms=timeout_ms)
        if not isinstance(response, self._type_to_class(response_type)):
            raise RpcError(
                f"expected {self._type_to_class(response_type).__name__}, "
                f"got {type(response).__name__}"
            )
        return response

    @staticmethod
    def _type_to_class(t: int) -> type:
        if t == MSG_PING:
            return Ping
        if t == MSG_FIND_NODE_REQUEST:
            return FindNodeRequest
        if t == MSG_FIND_VALUE_REQUEST:
            return FindValueRequest
        if t == MSG_STORE_REQUEST:
            return StoreRequest
        raise ValueError(f"unknown request type 0x{t:02X}")

    def store_remote(
        self, contact: Contact, key: bytes, record: NodeRecord
    ) -> StoreResponse:
        msg = StoreRequest(
            sender=self.local_contact(),
            key=key,
            record=record.to_dict(),
        )
        resp = self.send_request(
            contact, msg, timeout_ms=self.config.read_timeout_ms
        )
        if not isinstance(resp, StoreResponse):
            raise RpcError(
                f"expected StoreResponse, got {type(resp).__name__}"
            )
        return resp

    def find_value(
        self, contact: Contact, key: bytes
    ) -> FindValueResponse:
        msg = FindValueRequest(sender=self.local_contact(), key=key)
        resp = self.send_request(
            contact, msg, timeout_ms=self.config.read_timeout_ms
        )
        if not isinstance(resp, FindValueResponse):
            raise RpcError(
                f"expected FindValueResponse, got {type(resp).__name__}"
            )
        return resp

    # ------------------------------------------------------------------
    # публичный фасад DHT (ТЗ §7)
    # ------------------------------------------------------------------

    def put_record(
        self,
        key: bytes,
        record: NodeRecord,
        replication: int | None = None,
    ) -> StoreResult:
        return dht_put_record(
            self,
            key,
            record,
            replication=(
                replication
                if replication is not None
                else self.config.replication_factor
            ),
        )

    def get_record(self, key: bytes) -> NodeRecord | None:
        return dht_find_value(self, key).record

    # ------------------------------------------------------------------
    # фоновые циклы
    # ------------------------------------------------------------------

    def _republish_loop(self) -> None:
        interval = max(1.0, float(self.config.republish_interval_s))
        while not self._stop_event.is_set():
            try:
                rec = self.build_signed_record()
                key = node_record_key(rec.node_id)
                result = self.put_record(key, rec)
                log.info(
                    "republish key=%s acked=%d/%d success=%s",
                    key.hex()[:8],
                    result.acked_count,
                    result.required,
                    result.success,
                )
            except Exception:  # noqa: BLE001
                log.exception("republish failed")
            self._stop_event.wait(interval)

    def _store_sweep_loop(self) -> None:
        interval = max(5.0, float(self.config.store_refresh_s))
        while not self._stop_event.is_set():
            try:
                removed = self.store.expire_sweep()
                if removed:
                    log.info(
                        "store sweep: removed %d expired records", removed
                    )
            except Exception:  # noqa: BLE001
                log.exception("store sweep failed")
            self._stop_event.wait(interval)

    # ------------------------------------------------------------------
    # входящие соединения и кадры (без изменений)
    # ------------------------------------------------------------------

    def _on_connection(self, conn: Connection) -> None:
        try:
            for frame in conn.recv_frames():
                self._handle_frame(conn, frame)
        except ProtocolError as exc:
            self._log_protocol_error(conn, exc)
            self._try_send_error(
                conn, frame=None, code=exc.code, message=exc.message
            )
        except Exception:  # noqa: BLE001
            log.exception("connection id=%d failed", conn.connection_id)
        finally:
            log.info("connection id=%d closed", conn.connection_id)

    @staticmethod
    def _log_protocol_error(conn: Connection, exc: ProtocolError) -> None:
        if exc.code in _PROTOCOL_VIOLATIONS:
            log.error(
                "connection id=%d protocol violation: %s (%s)",
                conn.connection_id,
                exc.code,
                exc.message,
            )
        else:
            log.warning(
                "connection id=%d protocol error: %s (%s)",
                conn.connection_id,
                exc.code,
                exc.message,
            )

    def _handle_frame(self, conn: Connection, frame: Frame) -> None:
        log.info(
            "recv type=0x%02X request_id=%s len=%d",
            frame.type,
            frame.request_id.hex()[:8],
            len(frame.payload),
        )
        response = self.dispatcher.dispatch(frame)
        if response is None:
            return
        response_type = self.dispatcher.response_type_for(frame.type)
        if response_type is None:
            log.warning(
                "no response type for request type=0x%02X", frame.type
            )
            return
        from ..protocol.codec import PayloadError, encode_payload

        try:
            payload = encode_payload(response)
        except PayloadError as exc:
            log.error("failed to encode response: %s", exc)
            return
        out = Frame(
            version=self.config.protocol_version,
            type=response_type,
            flags=0,
            request_id=frame.request_id,
            payload=payload,
        )
        conn.send_frame(out)
        log.info(
            "sent type=0x%02X request_id=%s len=%d",
            out.type,
            out.request_id.hex()[:8],
            len(out.payload),
        )

    def _try_send_error(
        self,
        conn: Connection,
        frame: Frame | None,
        code: str,
        message: str,
    ) -> None:
        if conn.closed:
            return
        request_id = frame.request_id if frame is not None else b"\x00" * 16
        from ..protocol.codec import encode_payload

        try:
            payload = encode_payload(
                ErrorMessage(code=code, message=message)
            )
            out = Frame(
                version=self.config.protocol_version,
                type=0x7F,
                flags=0,
                request_id=request_id,
                payload=payload,
            )
            conn.send_frame(out)
        except Exception:  # noqa: BLE001
            log.debug("could not send ERROR frame", exc_info=True)

    # ------------------------------------------------------------------
    # исходящие запросы
    # ------------------------------------------------------------------

    def send_request(
        self,
        contact: Contact,
        message: object,
        timeout_ms: int | None = None,
    ) -> object:
        from ..protocol.codec import (
            PayloadError,
            decode_payload,
            encode_payload,
        )

        timeout_ms = timeout_ms or self.config.read_timeout_ms
        message_type = self._message_type(message)
        request_id = secrets.token_bytes(16)
        payload = encode_payload(message)
        frame = Frame(
            version=self.config.protocol_version,
            type=message_type,
            flags=0,
            request_id=request_id,
            payload=payload,
        )

        try:
            sock = socket.create_connection(
                (contact.host, contact.port),
                timeout=self.config.connect_timeout_ms / 1000.0,
            )
        except OSError as exc:
            raise RpcError(f"connect failed: {exc}") from exc

        sock.settimeout(timeout_ms / 1000.0)
        conn = Connection(
            sock=sock,
            peer=(contact.host, contact.port),
            decoder=FrameDecoder(
                protocol_version=self.config.protocol_version,
                max_frame_payload=self.config.max_frame_payload,
                allowed_types=set(ALLOWED_TYPES),
            ),
            connection_id=0,
        )
        try:
            conn.send_frame(frame)
            log.info(
                "sent request type=0x%02X request_id=%s",
                message_type,
                request_id.hex()[:8],
            )
            for resp in conn.recv_frames():
                if resp.request_id != request_id:
                    log.warning(
                        "ignoring response with unexpected request_id=%s",
                        resp.request_id.hex()[:8],
                    )
                    continue
                log.info(
                    "recv response type=0x%02X request_id=%s",
                    resp.type,
                    resp.request_id.hex()[:8],
                )
                return decode_payload(resp.type, resp.payload)
            raise RpcError("connection closed before response")
        except ProtocolError as exc:
            raise RpcError(
                f"protocol error: {exc.code} {exc.message}"
            ) from exc
        finally:
            conn.close()

    @staticmethod
    def _message_type(message: object) -> int:
        if isinstance(message, Ping):
            return MSG_PING
        if isinstance(message, FindNodeRequest):
            return MSG_FIND_NODE_REQUEST
        if isinstance(message, FindValueRequest):
            return MSG_FIND_VALUE_REQUEST
        if isinstance(message, StoreRequest):
            return MSG_STORE_REQUEST
        raise ValueError(
            f"unsupported request message: {type(message).__name__}"
        )

    # ------------------------------------------------------------------
    # PING
    # ------------------------------------------------------------------

    def _send_ping_only(self, contact: Contact) -> bool:
        try:
            msg = Ping(
                sender=self.local_contact(),
                timestamp_ms=int(time.time() * 1000),
            )
            self.send_request(
                contact, msg, timeout_ms=self.config.ping_timeout_ms
            )
            return True
        except RpcError:
            return False

    def _ping_lru(self, contact: Contact) -> bool:
        return self._send_ping_only(contact)

    def ping(self, contact: Contact) -> Pong:
        msg = Ping(
            sender=self.local_contact(),
            timestamp_ms=int(time.time() * 1000),
        )
        response = self.send_request(
            contact, msg, timeout_ms=self.config.ping_timeout_ms
        )
        if not isinstance(response, Pong):
            raise RpcError(
                f"expected Pong, got {type(response).__name__}"
            )
        self.routing.add_or_update(
            response.responder, ping_lru=self._ping_lru
        )
        return response

    def ping_raw(
        self, host: str, port: int, timeout_ms: int | None = None
    ) -> Pong:
        timeout_ms = timeout_ms or self.config.ping_timeout_ms
        request_id = secrets.token_bytes(16)
        msg = Ping(
            sender=self.local_contact(),
            timestamp_ms=int(time.time() * 1000),
        )
        from ..protocol.codec import decode_payload, encode_payload

        payload = encode_payload(msg)
        frame = Frame(
            version=self.config.protocol_version,
            type=MSG_PING,
            flags=0,
            request_id=request_id,
            payload=payload,
        )

        try:
            sock = socket.create_connection(
                (host, port),
                timeout=self.config.connect_timeout_ms / 1000.0,
            )
        except OSError as exc:
            raise RpcError(f"bootstrap connect failed: {exc}") from exc

        sock.settimeout(timeout_ms / 1000.0)
        conn = Connection(
            sock=sock,
            peer=(host, port),
            decoder=FrameDecoder(
                protocol_version=self.config.protocol_version,
                max_frame_payload=self.config.max_frame_payload,
                allowed_types=set(ALLOWED_TYPES),
            ),
            connection_id=0,
        )
        try:
            conn.send_frame(frame)
            log.info(
                "sent raw PING to %s:%d request_id=%s",
                host,
                port,
                request_id.hex()[:8],
            )
            for resp in conn.recv_frames():
                if resp.request_id != request_id:
                    log.warning(
                        "ignoring response with unexpected request_id=%s",
                        resp.request_id.hex()[:8],
                    )
                    continue
                response = decode_payload(resp.type, resp.payload)
                if not isinstance(response, Pong):
                    raise RpcError(
                        f"expected Pong, got {type(response).__name__}"
                    )
                log.info(
                    "recv raw PONG from %s:%d node=%s",
                    host,
                    port,
                    response.responder.node_id.hex()[:8],
                )
                return response
            raise RpcError("connection closed before PONG")
        except ProtocolError as exc:
            raise RpcError(
                f"protocol error: {exc.code} {exc.message}"
            ) from exc
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # FIND_NODE
    # ------------------------------------------------------------------

    def find_node(
        self, contact: Contact, target_node_id: bytes
    ) -> FindNodeResponse:
        if len(target_node_id) != 32:
            raise ValueError("target_node_id must be 32 bytes")

        msg = FindNodeRequest(
            sender=self.local_contact(),
            target_node_id=target_node_id,
        )
        response = self.send_request(
            contact, msg, timeout_ms=self.config.read_timeout_ms
        )
        if not isinstance(response, FindNodeResponse):
            raise RpcError(
                f"expected FindNodeResponse, got "
                f"{type(response).__name__}"
            )
        if response.target_node_id != target_node_id:
            raise RpcError(
                "FIND_NODE response target_node_id mismatch: "
                f"{response.target_node_id.hex()[:8]} != "
                f"{target_node_id.hex()[:8]}"
            )

        self.routing.add_or_update(
            response.responder, ping_lru=self._ping_lru
        )

        seen = {self.identity.node_id, response.responder.node_id}
        added = 0
        for c in response.contacts:
            if c.node_id in seen:
                continue
            seen.add(c.node_id)
            self.routing.add_or_update(c, ping_lru=self._ping_lru)
            added += 1

        log.info(
            "FIND_NODE done: target=%s responder=%s contacts=%d added=%d",
            target_node_id.hex()[:8],
            response.responder.node_id.hex()[:8],
            len(response.contacts),
            added,
        )
        return response

    # ------------------------------------------------------------------
    # JOIN
    # ------------------------------------------------------------------

    def join(self, bootstrap_peers: list[str] | tuple[str, ...]):
        from .bootstrap import join_network

        return join_network(self, bootstrap_peers)