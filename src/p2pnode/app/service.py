from __future__ import annotations

import json
import logging
import queue
import secrets
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import TYPE_CHECKING

from ..protocol.codec import (
    decode_payload,
    encode_payload,
)
from ..protocol.constants import (
    MSG_APP_ACK,
    MSG_APP_MESSAGE,
)
from ..protocol.messages import (
    AppAck,
    AppMessage,
    Contact,
)
from ..tunnel.e2e import E2ESession

if TYPE_CHECKING:
    from ..node.node import Node

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class SentMessage:
    message_id: bytes
    receiver_node_id: bytes
    tunnel_id: bytes
    payload_len: int
    timestamp_ms: int
    delivered: bool
    duration_ms: int
    error: str = ""


@dataclass(frozen=True)
class ReceivedMessage:
    message_id: bytes
    sender_node_id: bytes
    tunnel_id: bytes
    payload_len: int
    timestamp_ms: int
    received_at_ms: int
    payload: bytes = b""


class AppService:
    """Прикладной сервис (ТЗ §13.1, §11.2)."""

    def __init__(self, node: "Node") -> None:
        self._node = node
        self._lock = threading.RLock()
        self._seen_message_ids: OrderedDict[
            bytes, None
        ] = OrderedDict()
        self._seen_max = 1024
        self._sent: list[SentMessage] = []
        self._received: list[ReceivedMessage] = []
        self._history_path = (
            node.config.node_state_dir
            / "app_history.json"
        )
        self._e2e_sessions: dict[
            bytes, E2ESession
        ] = {}
        self._load_history()

    # ------------------------------------------------------------------
    # персистентность истории
    # ------------------------------------------------------------------

    def _load_history(self) -> None:
        if not self._history_path.exists():
            return
        try:
            raw = json.loads(
                self._history_path.read_text(
                    encoding="utf-8"
                )
            )
        except (OSError, json.JSONDecodeError):
            return
        for item in raw.get("sent", []):
            try:
                self._sent.append(
                    SentMessage(
                        message_id=bytes.fromhex(
                            item["message_id"]
                        ),
                        receiver_node_id=bytes.fromhex(
                            item["receiver_node_id"]
                        ),
                        tunnel_id=bytes.fromhex(
                            item["tunnel_id"]
                        ),
                        payload_len=int(
                            item["payload_len"]
                        ),
                        timestamp_ms=int(
                            item["timestamp_ms"]
                        ),
                        delivered=bool(
                            item["delivered"]
                        ),
                        duration_ms=int(
                            item["duration_ms"]
                        ),
                        error=item.get("error", ""),
                    )
                )
            except (KeyError, ValueError):
                continue
        for item in raw.get("received", []):
            try:
                self._received.append(
                    ReceivedMessage(
                        message_id=bytes.fromhex(
                            item["message_id"]
                        ),
                        sender_node_id=bytes.fromhex(
                            item["sender_node_id"]
                        ),
                        tunnel_id=bytes.fromhex(
                            item["tunnel_id"]
                        ),
                        payload_len=int(
                            item["payload_len"]
                        ),
                        timestamp_ms=int(
                            item["timestamp_ms"]
                        ),
                        received_at_ms=int(
                            item["received_at_ms"]
                        ),
                        payload=bytes.fromhex(
                            item.get("payload", "")
                        ),
                    )
                )
            except (KeyError, ValueError):
                continue

    def _persist_history(self) -> None:
        data = {
            "sent": [
                {
                    "message_id": m.message_id.hex(),
                    "receiver_node_id": (
                        m.receiver_node_id.hex()
                    ),
                    "tunnel_id": m.tunnel_id.hex(),
                    "payload_len": m.payload_len,
                    "timestamp_ms": m.timestamp_ms,
                    "delivered": m.delivered,
                    "duration_ms": m.duration_ms,
                    "error": m.error,
                }
                for m in self._sent
            ],
            "received": [
                {
                    "message_id": m.message_id.hex(),
                    "sender_node_id": (
                        m.sender_node_id.hex()
                    ),
                    "tunnel_id": m.tunnel_id.hex(),
                    "payload_len": m.payload_len,
                    "timestamp_ms": m.timestamp_ms,
                    "received_at_ms": m.received_at_ms,
                    "payload": m.payload.hex(),
                }
                for m in self._received
            ],
        }
        tmp = self._history_path.with_suffix(
            ".tmp"
        )
        tmp.write_text(
            json.dumps(
                data, indent=2, ensure_ascii=False
            ),
            encoding="utf-8",
        )
        tmp.replace(self._history_path)

    # ------------------------------------------------------------------
    # дедупликация
    # ------------------------------------------------------------------

    def _is_duplicate(
        self, message_id: bytes
    ) -> bool:
        with self._lock:
            if (
                message_id in self._seen_message_ids
            ):
                self._seen_message_ids.move_to_end(
                    message_id
                )
                return True
            self._seen_message_ids[
                message_id
            ] = None
            while (
                len(self._seen_message_ids)
                > self._seen_max
            ):
                self._seen_message_ids.popitem(
                    last=False
                )
            return False

    # ------------------------------------------------------------------
    # исходящие
    # ------------------------------------------------------------------

    def send_message(
        self,
        receiver: Contact,
        payload: bytes,
        tunnel_id: bytes | None = None,
    ) -> SentMessage:
        started = time.monotonic()
        timestamp_ms = int(time.time() * 1000)
        message_id = secrets.token_bytes(16)

        if tunnel_id is None:
            build_res = self._node.build_tunnel(
                receiver, max_hops=3
            )
            if not build_res.success:
                rec = SentMessage(
                    message_id=message_id,
                    receiver_node_id=receiver.node_id,
                    tunnel_id=b"\x00" * 16,
                    payload_len=len(payload),
                    timestamp_ms=timestamp_ms,
                    delivered=False,
                    duration_ms=int(
                        (time.monotonic() - started)
                        * 1000
                    ),
                    error=(
                        f"build_tunnel failed: "
                        f"{build_res.error}"
                    ),
                )
                with self._lock:
                    self._sent.append(rec)
                    self._persist_history()
                return rec
            tunnel_id = build_res.tunnel_id

        app_msg = AppMessage(
            sender=self._node.local_contact(),
            receiver=receiver,
            message_id=message_id,
            timestamp_ms=timestamp_ms,
            payload=payload,
        )
        plaintext = encode_payload(app_msg)

        try:
            e2e = E2ESession(
                self._node,
                tunnel_id,
                receiver,
                is_client=True,
            )
            e2e.handshake()
            with self._lock:
                self._e2e_sessions[
                    tunnel_id
                ] = e2e
            e2e.encrypt(plaintext)

            # FIX: после encrypt tunnel_id мог измениться
            # (на будущее). Используем актуальный.
            actual_tunnel_id = e2e.tunnel_id
            if actual_tunnel_id != tunnel_id:
                with self._lock:
                    self._e2e_sessions.pop(
                        tunnel_id, None
                    )
                    self._e2e_sessions[
                        actual_tunnel_id
                    ] = e2e
                tunnel_id = actual_tunnel_id

            # FIX: читаем из очереди, пока не получим
            # непустой AppAck. TLS 1.3 server может
            # прислать NewSessionTicket / ChangeCipherSpec
            # после handshake — decrypt вернёт b"".
            delivered = False
            error = "APP_ACK timeout"
            deadline = time.monotonic() + (
                self._node.config.read_timeout_ms
                / 1000.0
            )
            while time.monotonic() < deadline:
                remaining_ms = int(
                    (deadline - time.monotonic())
                    * 1000
                )
                if remaining_ms <= 0:
                    break
                ack_ciphertext = (
                    self._node.tunnel_manager
                    .wait_for_tunnel_data(
                        tunnel_id,
                        timeout_ms=remaining_ms,
                    )
                )
                if ack_ciphertext is None:
                    break
                ack_plain = e2e.decrypt(
                    ack_ciphertext
                )
                if not ack_plain:
                    # handshake-фрагмент — пропускаем
                    continue
                try:
                    ack = decode_payload(
                        MSG_APP_ACK, ack_plain
                    )
                except Exception:
                    continue
                if isinstance(ack, AppAck):
                    delivered = ack.delivered
                    error = (
                        "" if delivered
                        else "not delivered"
                    )
                    break
                else:
                    error = (
                        f"expected AppAck, got "
                        f"{type(ack).__name__}"
                    )
        except Exception as exc:
            log.warning(
                "send_message: E2E failed: %s", exc
            )
            delivered = False
            error = str(exc)

        rec = SentMessage(
            message_id=message_id,
            receiver_node_id=receiver.node_id,
            tunnel_id=tunnel_id,
            payload_len=len(payload),
            timestamp_ms=timestamp_ms,
            delivered=delivered,
            duration_ms=int(
                (time.monotonic() - started) * 1000
            ),
            error=error,
        )
        with self._lock:
            self._sent.append(rec)
            self._persist_history()
        log.info(
            "send_message: message_id=%s delivered=%s "
            "duration_ms=%d",
            message_id.hex()[:8],
            delivered,
            rec.duration_ms,
        )
        return rec

    # ------------------------------------------------------------------
    # входящие: E2E TLS на получателе
    # ------------------------------------------------------------------

    def on_e2e_data(
        self, tunnel_id: bytes, payload: bytes
    ) -> None:
        with self._lock:
            e2e = self._e2e_sessions.get(
                tunnel_id
            )
        if e2e is None:
            e2e = E2ESession(
                self._node,
                tunnel_id,
                None,
                is_client=False,
            )
            with self._lock:
                self._e2e_sessions[
                    tunnel_id
                ] = e2e
            self._node.tunnel_manager._put_tunnel_data(
                tunnel_id, payload
            )
            t = threading.Thread(
                target=self._receiver_e2e_handshake,
                args=(tunnel_id, e2e),
                daemon=True,
            )
            t.start()
            return
        if not e2e.established:
            self._node.tunnel_manager._put_tunnel_data(
                tunnel_id, payload
            )
            return
        self._process_e2e_payload(
            tunnel_id, e2e, payload
        )

    def _process_e2e_payload(
        self,
        tunnel_id: bytes,
        e2e: E2ESession,
        payload: bytes,
    ) -> None:
        try:
            plaintext = e2e.decrypt(payload)
            if not plaintext:
                return
            app_msg = decode_payload(
                MSG_APP_MESSAGE, plaintext
            )
            if isinstance(app_msg, AppMessage):
                ack = self.on_message(
                    app_msg, tunnel_id=tunnel_id
                )
                ack_bytes = encode_payload(ack)
                e2e.encrypt(ack_bytes)
        except Exception:  # noqa: BLE001
            log.exception(
                "on_e2e_data: decrypt/on_message failed"
            )

    def _receiver_e2e_handshake(
        self,
        tunnel_id: bytes,
        e2e: E2ESession,
    ) -> None:
        try:
            e2e.handshake()
            log.info(
                "receiver e2e handshake done "
                "tunnel=%s",
                tunnel_id.hex()[:8],
            )
            self._drain_e2e_queue(tunnel_id, e2e)
        except Exception:  # noqa: BLE001
            log.exception(
                "receiver e2e handshake failed"
            )

    def _drain_e2e_queue(
        self,
        tunnel_id: bytes,
        e2e: E2ESession,
    ) -> None:
        q = self._node.tunnel_manager._get_rx_queue(
            tunnel_id
        )
        while True:
            try:
                payload = q.get_nowait()
            except queue.Empty:
                break
            self._process_e2e_payload(
                tunnel_id, e2e, payload
            )

    # ------------------------------------------------------------------
    # входящие: APP_MESSAGE
    # ------------------------------------------------------------------

    def on_message(
        self,
        app_msg: AppMessage,
        tunnel_id: bytes | None = None,
    ) -> AppAck:
        if (
            app_msg.receiver.node_id
            != self._node.identity.node_id
        ):
            log.warning(
                "on_message: not for us "
                "(receiver=%s)",
                app_msg.receiver.node_id.hex()[:8],
            )
            return AppAck(
                responder=self._node.local_contact(),
                message_id=app_msg.message_id,
                delivered=False,
            )

        if self._is_duplicate(app_msg.message_id):
            log.warning(
                "on_message: duplicate message_id=%s "
                "rejected",
                app_msg.message_id.hex()[:8],
            )
            return AppAck(
                responder=self._node.local_contact(),
                message_id=app_msg.message_id,
                delivered=False,
            )

        now = int(time.time() * 1000)
        rec = ReceivedMessage(
            message_id=app_msg.message_id,
            sender_node_id=app_msg.sender.node_id,
            tunnel_id=tunnel_id or b"\x00" * 16,
            payload_len=len(app_msg.payload),
            timestamp_ms=app_msg.timestamp_ms,
            received_at_ms=now,
            payload=app_msg.payload,
        )
        with self._lock:
            self._received.append(rec)
            self._persist_history()
        log.info(
            "on_message: received message_id=%s "
            "from=%s len=%d",
            app_msg.message_id.hex()[:8],
            app_msg.sender.node_id.hex()[:8],
            len(app_msg.payload),
        )
        return AppAck(
            responder=self._node.local_contact(),
            message_id=app_msg.message_id,
            delivered=True,
        )

    # ------------------------------------------------------------------
    # входящие: APP_ACK (через E2E TLS — no-op)
    # ------------------------------------------------------------------

    def on_ack(self, ack: AppAck) -> None:
        log.debug(
            "on_ack: message_id=%s delivered=%s "
            "(no-op, handled in send_message)",
            ack.message_id.hex()[:8],
            ack.delivered,
        )

    # ------------------------------------------------------------------
    # история / диагностика
    # ------------------------------------------------------------------

    def get_sent_history(self) -> list[SentMessage]:
        with self._lock:
            return list(self._sent)

    def get_received_history(
        self,
    ) -> list[ReceivedMessage]:
        with self._lock:
            return list(self._received)

    def get_route_info(
        self, tunnel_id: bytes
    ) -> dict | None:
        tunnel = self._node.get_tunnel_state(
            tunnel_id
        )
        if tunnel is None:
            return None
        return {
            "tunnel_id": tunnel_id.hex(),
            "state": tunnel.state.value,
            "hops": tunnel.route.hop_count,
            "route": [
                c.node_id.hex()[:16]
                for c in tunnel.route.full_chain
            ],
        }