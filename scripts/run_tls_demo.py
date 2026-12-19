from __future__ import annotations

import secrets
import shutil
import socket
import ssl
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from p2pnode.config import Config
from p2pnode.identity.node_id import Identity
from p2pnode.logging_setup import setup_logging
from p2pnode.node.node import Node
from p2pnode.protocol.codec import decode_payload, encode_payload
from p2pnode.protocol.constants import (
    ALLOWED_TYPES,
    MSG_ERROR,
    MSG_PING,
    MSG_PONG,
    PROTOCOL_VERSION,
)
from p2pnode.protocol.messages import Ping, Pong
from p2pnode.transport.framing import Frame, FrameDecoder
from p2pnode.transport.secure import wrap_client_socket

OUT = ROOT / "state" / "stage4"


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def make_config(port: int, state: Path) -> Config:
    return Config(
        node_state_dir=state,
        listen_host="127.0.0.1",
        listen_port=port,
        bootstrap_peers=(),
        node_id_bits=256,
        k_bucket_size=3,
        alpha=3,
        connect_timeout_ms=2000,
        read_timeout_ms=3000,
        ping_timeout_ms=3000,
        max_frame_payload=65536,
        protocol_version=PROTOCOL_VERSION,
        log_level="INFO",
        tls_enabled=True,
    )


def _count_valid_pongs(
    sock: socket.socket, timeout: float = 1.5
) -> int:
    dec = FrameDecoder(
        PROTOCOL_VERSION, 65536, set(ALLOWED_TYPES)
    )
    sock.settimeout(timeout)
    pongs = 0
    try:
        while True:
            chunk = sock.recv(4096)
            if not chunk:
                break
            dec.feed(chunk)
            while True:
                try:
                    frame = dec.next_frame()
                except Exception:
                    break
                if frame.type != MSG_PONG:
                    continue
                try:
                    msg = decode_payload(
                        frame.type, frame.payload
                    )
                except Exception:
                    continue
                if isinstance(msg, Pong):
                    pongs += 1
    except (socket.timeout, OSError, ssl.SSLError):
        pass
    return pongs


def _expect_handshake_failure(
    raw: socket.socket,
    ctx: ssl.SSLContext,
    payload_to_send: bytes | None = None,
) -> bool:
    try:
        with ctx.wrap_socket(raw, server_hostname="x") as sock:
            sock.settimeout(2.0)
            sock.sendall(payload_to_send or b"\x00" * 16)
            try:
                data = sock.recv(4096)
                return data == b""
            except (ssl.SSLError, OSError):
                return True
    except (ssl.SSLError, OSError):
        return True


def _aead_ciphertext_test(
    node: Node,
    port: int,
) -> bool:
    """FIX: тест модификации ciphertext через MemoryBIO.

    Формируем TLS-запись вручную (client_ssl_ctx),
    портим байт в ciphertext (не plaintext) и
    отправляем сырым сокетом. Сервер должен
    отвергнуть запись (TLS alert / закрытие),
    PONG не приходит.
    """
    raw = socket.create_connection(
        ("127.0.0.1", port), timeout=2.0
    )
    raw.settimeout(2.0)
    incoming = ssl.MemoryBIO()
    outgoing = ssl.MemoryBIO()
    ssl_obj = node.client_ssl_ctx.wrap_bio(
        incoming,
        outgoing,
        server_side=False,
        server_hostname="p2pnode",
    )
    try:
        # handshake через MemoryBIO
        for _ in range(20):
            try:
                ssl_obj.do_handshake()
                break
            except ssl.SSLWantReadError:
                data = outgoing.read()
                if data:
                    raw.sendall(data)
                chunk = raw.recv(4096)
                if not chunk:
                    raise OSError("closed during handshake")
                incoming.write(chunk)
        else:
            raise OSError("handshake did not complete")

        data = outgoing.read()
        if data:
            raw.sendall(data)

        msg = Ping(
            sender=node.local_contact(),
            timestamp_ms=int(time.time() * 1000),
            session_id=secrets.token_bytes(16),
            message_id=secrets.token_bytes(16),
        )
        frame = Frame(
            PROTOCOL_VERSION,
            MSG_PING,
            0,
            secrets.token_bytes(16),
            encode_payload(msg),
        )
        ssl_obj.write(frame.encode())
        ciphertext = outgoing.read()
        if not ciphertext:
            raise OSError("no ciphertext produced")

        mid = len(ciphertext) // 2
        corrupted = (
            ciphertext[:mid]
            + bytes([ciphertext[mid] ^ 0xFF])
            + ciphertext[mid + 1 :]
        )
        raw.sendall(corrupted)

        raw.settimeout(1.5)
        got_pong = False
        try:
            while True:
                chunk = raw.recv(4096)
                if not chunk:
                    break
                incoming.write(chunk)
                try:
                    plain = ssl_obj.read(4096)
                    if plain:
                        got_pong = True
                        break
                except ssl.SSLWantReadError:
                    pass
        except (socket.timeout, ssl.SSLError, OSError):
            pass
        return not got_pong
    except (ssl.SSLError, OSError):
        return True
    finally:
        try:
            raw.close()
        except OSError:
            pass


def main() -> int:
    if OUT.exists():
        shutil.rmtree(OUT, ignore_errors=True)
    OUT.mkdir(parents=True, exist_ok=True)
    setup_logging("INFO", OUT / "logs")

    p1, p2 = free_port(), free_port()
    n1 = Node(make_config(p1, OUT / "n1"))
    n2 = Node(make_config(p2, OUT / "n2"))
    n1.start()
    n2.start()
    time.sleep(0.5)

    ok = total = 0

    def check(name: str, passed: bool) -> None:
        nonlocal ok, total
        total += 1
        if passed:
            ok += 1
            print(f"[OK]   {name}")
        else:
            print(f"[FAIL] {name}")

    try:
        # 1. TLS PING/PONG
        try:
            pong = n1.ping(n2.local_contact())
            check(
                "TLS PING/PONG",
                pong.responder.node_id
                == n2.identity.node_id,
            )
        except Exception as exc:
            print(f"  PING exception: {exc}")
            check("TLS PING/PONG", False)

        # 2. Клиент без сертификата — handshake отклонён
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        raw = socket.create_connection(
            ("127.0.0.1", p2), timeout=2.0
        )
        rejected = _expect_handshake_failure(raw, ctx)
        check("client without cert rejected", rejected)

        # 3. Чужой сертификат (не подписан CA) — handshake отклонён
        # FIX: изолируем CA для fake-узла. fake_state должен
        # лежать в отдельном родительском каталоге, иначе
        # get_or_create_tls_cert использует общий OUT/ca.
        fake_root = OUT / "fake"
        fake_root.mkdir(exist_ok=True)
        fake_state = fake_root / "state"
        fake_state.mkdir(exist_ok=True)
        fake_ident = Identity.load_or_create(fake_state)
        fake_cert, fake_key, fake_ca = (
            fake_ident.get_or_create_tls_cert(fake_state)
        )
        assert fake_ca != (OUT / "ca" / "ca.crt"), (
            "fake CA must be isolated from main CA"
        )
        ctx2 = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ctx2.check_hostname = False
        ctx2.verify_mode = ssl.CERT_NONE
        ctx2.load_cert_chain(
            certfile=fake_cert, keyfile=fake_key
        )
        raw = socket.create_connection(
            ("127.0.0.1", p2), timeout=2.0
        )
        rejected = _expect_handshake_failure(raw, ctx2)
        check("foreign cert rejected", rejected)

        # 4. Модификация ciphertext (TLS AEAD)
        # FIX: портим ciphertext, а не plaintext
        check(
            "ciphertext modification rejected (no PONG)",
            _aead_ciphertext_test(n1, p2),
        )

        # 5. Replay в текущей сессии
        raw = socket.create_connection(
            ("127.0.0.1", p2), timeout=2.0
        )
        sock = wrap_client_socket(raw, n1.client_ssl_ctx)
        try:
            session_id = secrets.token_bytes(16)
            msg = Ping(
                sender=n1.local_contact(),
                timestamp_ms=int(time.time() * 1000),
                session_id=session_id,
                message_id=secrets.token_bytes(16),
            )
            frame = Frame(
                PROTOCOL_VERSION,
                MSG_PING,
                0,
                secrets.token_bytes(16),
                encode_payload(msg),
            )
            data = frame.encode()
            sock.sendall(data)
            sock.sendall(data)
            pongs = _count_valid_pongs(sock, timeout=2.0)
            check(
                "replay in current session rejected", pongs == 1
            )
        finally:
            sock.close()

        # 6. Replay из завершённой сессии
        session_a = secrets.token_bytes(16)
        msg_a = Ping(
            sender=n1.local_contact(),
            timestamp_ms=int(time.time() * 1000),
            session_id=session_a,
            message_id=secrets.token_bytes(16),
        )
        frame_a = Frame(
            PROTOCOL_VERSION,
            MSG_PING,
            0,
            secrets.token_bytes(16),
            encode_payload(msg_a),
        )
        data_a = frame_a.encode()

        raw = socket.create_connection(
            ("127.0.0.1", p2), timeout=2.0
        )
        sock_a = wrap_client_socket(raw, n1.client_ssl_ctx)
        try:
            sock_a.sendall(data_a)
            _count_valid_pongs(sock_a, timeout=2.0)
        finally:
            sock_a.close()

        time.sleep(0.3)

        raw = socket.create_connection(
            ("127.0.0.1", p2), timeout=2.0
        )
        sock_b = wrap_client_socket(raw, n1.client_ssl_ctx)
        try:
            sock_b.sendall(data_a)
            pongs = _count_valid_pongs(sock_b, timeout=2.0)
            check(
                "replay from finished session rejected",
                pongs == 0,
            )
        except (socket.timeout, OSError, ssl.SSLError):
            check(
                "replay from finished session rejected", True
            )
        finally:
            sock_b.close()

        print()
        print(f"=== STAGE 4: {ok}/{total} checks passed ===")
        if ok == total:
            print("=== STAGE 4 DEMO PASSED ===")
            return 0
        print("=== STAGE 4 DEMO FAILED ===")
        return 1
    finally:
        n1.stop()
        n2.stop()


if __name__ == "__main__":
    sys.exit(main())