from __future__ import annotations

import socket
import tempfile
import threading
import time
import unittest
from pathlib import Path

from p2pnode.config import Config
from p2pnode.node.node import Node
from p2pnode.protocol.constants import PROTOCOL_VERSION
from p2pnode.protocol.messages import Contact


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def _make_config(
    port: int, state_dir: Path, tls: bool = True
) -> Config:
    return Config(
        node_state_dir=state_dir,
        listen_host="127.0.0.1",
        listen_port=port,
        bootstrap_peers=(),
        node_id_bits=256,
        k_bucket_size=3,
        alpha=3,
        connect_timeout_ms=1000,
        read_timeout_ms=2000,
        ping_timeout_ms=1000,
        max_frame_payload=65536,
        protocol_version=PROTOCOL_VERSION,
        log_level="INFO",
        tls_enabled=tls,
    )


class _SniffProxy:
    """Прозрачный TCP-прокси, записывающий
    все проходящие байты."""

    def __init__(self, listen_port: int, target_port: int):
        self._listen_port = listen_port
        self._target_port = target_port
        self._captured = bytearray()
        self._lock = threading.Lock()
        self._sock: socket.socket | None = None
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()

    def start(self) -> None:
        s = socket.socket()
        s.setsockopt(
            socket.SOL_SOCKET, socket.SO_REUSEADDR, 1
        )
        s.bind(("127.0.0.1", self._listen_port))
        s.listen(16)
        s.settimeout(0.2)
        self._sock = s
        self._thread = threading.Thread(
            target=self._loop, daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
        if self._thread is not None:
            self._thread.join(timeout=2.0)

    @property
    def captured(self) -> bytes:
        with self._lock:
            return bytes(self._captured)

    def _record(self, data: bytes) -> None:
        with self._lock:
            self._captured.extend(data)

    def _pipe(
        self,
        src: socket.socket,
        dst: socket.socket,
    ) -> None:
        try:
            while not self._stop.is_set():
                try:
                    chunk = src.recv(4096)
                except socket.timeout:
                    continue
                except OSError:
                    break
                if not chunk:
                    break
                self._record(chunk)
                try:
                    dst.sendall(chunk)
                except OSError:
                    break
        finally:
            try:
                dst.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def _loop(self) -> None:
        assert self._sock is not None
        while not self._stop.is_set():
            try:
                client, _ = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            try:
                upstream = socket.create_connection(
                    ("127.0.0.1", self._target_port),
                    timeout=2.0,
                )
            except OSError:
                client.close()
                continue
            client.settimeout(0.5)
            upstream.settimeout(0.5)
            t1 = threading.Thread(
                target=self._pipe,
                args=(client, upstream),
                daemon=True,
            )
            t2 = threading.Thread(
                target=self._pipe,
                args=(upstream, client),
                daemon=True,
            )
            t1.start()
            t2.start()


class PcapNoPlaintextTests(unittest.TestCase):
    def test_payload_not_visible_in_raw_traffic(
        self,
    ) -> None:
        """ТЗ §16: в pcap отсутствует открытый
        прикладной текст."""
        secret_payload = b"TOP-SECRET-MESSAGE-42"
        with (
            tempfile.TemporaryDirectory() as d1,
            tempfile.TemporaryDirectory() as d2,
        ):
            p1, p2 = free_port(), free_port()
            n1 = Node(_make_config(p1, Path(d1)))
            n2 = Node(_make_config(p2, Path(d2)))
            n1.start()
            n2.start()
            proxy_port = free_port()
            proxy = _SniffProxy(proxy_port, p2)
            proxy.start()
            try:
                time.sleep(0.3)

                from p2pnode.protocol.messages import (
                    Contact,
                )

                contact_via_proxy = Contact(
                    node_id=n2.identity.node_id,
                    identity_algorithm=(
                        n2.identity.algorithm
                    ),
                    identity_public_key=(
                        n2.identity.public_key
                    ),
                    host="127.0.0.1",
                    port=proxy_port,
                )
                n1.ping(contact_via_proxy)

                from p2pnode.protocol.codec import (
                    encode_payload,
                )
                from p2pnode.protocol.messages import (
                    AppMessage,
                )

                msg = AppMessage(
                    sender=n1.local_contact(),
                    receiver=n2.local_contact(),
                    message_id=b"\xAA" * 16,
                    timestamp_ms=int(
                        time.time() * 1000
                    ),
                    payload=secret_payload,
                )
                n1.send_request(
                    contact_via_proxy,
                    msg,
                    timeout_ms=2000,
                )
                time.sleep(0.2)

                captured = proxy.captured
                self.assertGreater(len(captured), 0)
                self.assertNotIn(
                    secret_payload,
                    captured,
                    "plaintext payload visible in raw "
                    "traffic!",
                )

                # FIX: сохраняем перехват как артефакт
                # для сдачи (ТЗ §19).
                pcap_dir = (
                    Path("experiments")
                    / "out"
                    / "pcap"
                )
                pcap_dir.mkdir(
                    parents=True, exist_ok=True
                )
                (pcap_dir / "control.bin").write_bytes(
                    captured
                )
            finally:
                proxy.stop()
                n1.stop()
                n2.stop()


if __name__ == "__main__":
    unittest.main()