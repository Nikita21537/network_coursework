from __future__ import annotations

import logging
import secrets
import ssl
import threading
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ..node.node import Node

log = logging.getLogger(__name__)


class E2ESession:
    """End-to-end TLS 1.3-сессия поверх байтового
    туннеля (ТЗ §11.2)."""

    def __init__(
        self,
        node: "Node",
        tunnel_id: bytes,
        peer_contact,
        is_client: bool,
    ) -> None:
        self._node = node
        self._tunnel_id = tunnel_id
        self._peer = peer_contact
        self._is_client = is_client
        self._e2e_session_id = secrets.token_bytes(16)
        self._incoming_bio = ssl.MemoryBIO()
        self._outgoing_bio = ssl.MemoryBIO()
        self._lock = threading.Lock()
        self._established = False
        ctx = (
            node.client_ssl_ctx
            if is_client
            else node.server_ssl_ctx
        )
        if ctx is None:
            raise RuntimeError(
                "TLS context is not configured"
            )
        self._ssl = ctx.wrap_bio(
            self._incoming_bio,
            self._outgoing_bio,
            server_side=not is_client,
            server_hostname=None,
        )

    @property
    def tunnel_id(self) -> bytes:
        return self._tunnel_id

    @property
    def e2e_session_id(self) -> bytes:
        return self._e2e_session_id

    @property
    def established(self) -> bool:
        return self._established

    def _flush_outgoing(self) -> None:
        data = self._outgoing_bio.read()
        if not data:
            return
        if self._is_client:
            res = self._node.send_via_tunnel(
                self._tunnel_id,
                data,
                e2e_session_id=self._e2e_session_id,
                rebuild_on_fail=False,
            )
            if not res.success:
                raise OSError(
                    f"e2e send failed: {res.error}"
                )
            # FIX: send_via_tunnel с rebuild_on_fail=False
            # не меняет tunnel_id, но на случай будущих
            # изменений — синхронизируем.
            if res.tunnel_id != self._tunnel_id:
                self._tunnel_id = res.tunnel_id
        else:
            res = (
                self._node.tunnel_manager.send_back(
                    self._tunnel_id,
                    data,
                    e2e_session_id=self._e2e_session_id,
                )
            )
            if not res.success:
                raise OSError(
                    f"e2e send failed: {res.error}"
                )

    def _feed_incoming(
        self, data: bytes
    ) -> None:
        self._incoming_bio.write(data)

    def handshake(
        self, max_rounds: int = 20
    ) -> None:
        for _ in range(max_rounds):
            try:
                self._ssl.do_handshake()
                self._flush_outgoing()
                self._established = True
                log.info(
                    "e2e handshake done tunnel=%s "
                    "is_client=%s",
                    self._tunnel_id.hex()[:8],
                    self._is_client,
                )
                return
            except ssl.SSLWantReadError:
                self._flush_outgoing()
                data = (
                    self._node.tunnel_manager
                    .wait_for_tunnel_data(
                        self._tunnel_id,
                        timeout_ms=(
                            self._node.config
                            .read_timeout_ms
                        ),
                    )
                )
                if data is None:
                    raise OSError(
                        "e2e handshake timeout"
                    )
                self._feed_incoming(data)
            except ssl.SSLWantWriteError:
                self._flush_outgoing()
        raise OSError("e2e handshake failed")

    def encrypt(self, plaintext: bytes) -> None:
        if not self._established:
            raise RuntimeError(
                "e2e not established"
            )
        self._ssl.write(plaintext)
        # FIX: не вызываем ssl.read() здесь — TLS 1.3
        # write() сразу генерирует ApplicationData;
        # read() может съесть входящие handshake-
        # сообщения (NewSessionTicket) и привести к
        # пустому decrypt() в send_message.
        self._flush_outgoing()

    def decrypt(
        self, ciphertext: bytes
    ) -> bytes:
        if not self._established:
            raise RuntimeError(
                "e2e not established"
            )
        self._feed_incoming(ciphertext)
        out = bytearray()
        while True:
            try:
                chunk = self._ssl.read(4096)
                if not chunk:
                    break
                out.extend(chunk)
            except ssl.SSLWantReadError:
                break
        return bytes(out)

    def close(self) -> None:
        try:
            self._ssl.unwrap()
            self._flush_outgoing()
        except Exception:
            pass