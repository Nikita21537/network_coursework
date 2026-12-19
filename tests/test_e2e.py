from __future__ import annotations

import socket

import pytest

from p2pnode.config import Config
from p2pnode.node.node import Node
from p2pnode.protocol.constants import PROTOCOL_VERSION
from p2pnode.tunnel.e2e import E2ESession


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def _cfg(port, state):
    return Config(
        node_state_dir=state,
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
        log_level="WARNING",
        tls_enabled=True,
    )


@pytest.fixture()
def nodes(tmp_path):
    p1, p2 = free_port(), free_port()
    n1 = Node(_cfg(p1, tmp_path / "n1"))
    n2 = Node(_cfg(p2, tmp_path / "n2"))
    n1.start()
    n2.start()
    yield n1, n2
    n1.stop()
    n2.stop()


def _drive_handshake(
    client: E2ESession,
    server: E2ESession,
    max_rounds: int = 20,
) -> None:
    """Прогоняет TLS handshake между двумя E2ESession через MemoryBIO.

    Не использует encrypt()/decrypt() и не требует зарегистрированного
    tunnel_id в TunnelManager. Работает напрямую с _ssl, _outgoing_bio,
    _incoming_bio.
    """
    for _ in range(max_rounds):
        client_done = False
        server_done = False

        # client -> server
        try:
            client._ssl.do_handshake()
            client_done = True
        except Exception:
            pass
        if client._outgoing_bio.pending:
            data = client._outgoing_bio.read()
            if data:
                server._incoming_bio.write(data)

        # server -> client
        try:
            server._ssl.do_handshake()
            server_done = True
        except Exception:
            pass
        if server._outgoing_bio.pending:
            data = server._outgoing_bio.read()
            if data:
                client._incoming_bio.write(data)

        if client_done and server_done:
            client._established = True
            server._established = True
            return

    raise RuntimeError("handshake did not complete")


def _encrypt_raw(session: E2ESession, plaintext: bytes) -> bytes:
    """Шифрует plaintext через SSLObject и возвращает ciphertext.

    Не вызывает _flush_outgoing(), поэтому не требует tunnel_id.
    """
    session._ssl.write(plaintext)
    return session._outgoing_bio.read()


def _decrypt_raw(session: E2ESession, ciphertext: bytes) -> bytes:
    """Дешифрует ciphertext через SSLObject и возвращает plaintext.

    Не вызывает _feed_incoming() + _ssl.read() в цикле, как decrypt(),
    а делает это напрямую.
    """
    session._incoming_bio.write(ciphertext)
    out = bytearray()
    while True:
        try:
            chunk = session._ssl.read(4096)
            if not chunk:
                break
            out.extend(chunk)
        except Exception:
            break
    return bytes(out)


def test_e2e_handshake_and_roundtrip(nodes):
    n1, n2 = nodes
    tid = b"\x10" * 16
    client = E2ESession(n1, tid, n2.local_contact(), is_client=True)
    server = E2ESession(n2, tid, n1.local_contact(), is_client=False)

    _drive_handshake(client, server)

    ciphertext = _encrypt_raw(client, b"hello-e2e")
    assert ciphertext, "client produced no ciphertext"

    plain = _decrypt_raw(server, ciphertext)
    assert plain == b"hello-e2e"


def test_e2e_tampered_ciphertext(nodes):
    n1, n2 = nodes
    tid = b"\x11" * 16
    client = E2ESession(n1, tid, n2.local_contact(), is_client=True)
    server = E2ESession(n2, tid, n1.local_contact(), is_client=False)

    _drive_handshake(client, server)

    ciphertext = bytearray(_encrypt_raw(client, b"secret"))
    assert ciphertext, "client produced no ciphertext"
    ciphertext[len(ciphertext) // 2] ^= 0xFF

    plain = _decrypt_raw(server, bytes(ciphertext))
    assert plain == b""


def test_e2e_encrypt_before_handshake_raises(nodes):
    """encrypt() до handshake должен выбрасывать RuntimeError."""
    n1, n2 = nodes
    tid = b"\x12" * 16
    client = E2ESession(n1, tid, n2.local_contact(), is_client=True)
    with pytest.raises(RuntimeError, match="e2e not established"):
        client.encrypt(b"x")


def test_e2e_decrypt_before_handshake_raises(nodes):
    """decrypt() до handshake должен выбрасывать RuntimeError."""
    n1, n2 = nodes
    tid = b"\x13" * 16
    client = E2ESession(n1, tid, n2.local_contact(), is_client=True)
    with pytest.raises(RuntimeError, match="e2e not established"):
        client.decrypt(b"x")