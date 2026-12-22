from __future__ import annotations

import logging
import socket
import tempfile
import threading
import time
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


def make_config(port: int, state_dir: Path) -> Config:
    return Config(
        node_state_dir=state_dir,
        listen_host="127.0.0.1",
        listen_port=port,
        bootstrap_peers=(),
        node_id_bits=256,
        k_bucket_size=3,
        alpha=3,
        connect_timeout_ms=1000,
        read_timeout_ms=3000,
        ping_timeout_ms=1000,
        max_frame_payload=65536,
        protocol_version=PROTOCOL_VERSION,
        log_level="WARNING",
        tls_enabled=True,
    )


def contact_for(node: Node) -> Contact:
    return Contact(
        node_id=node.identity.node_id,
        identity_algorithm=node.identity.algorithm,
        identity_public_key=node.identity.public_key,
        host="127.0.0.1",
        port=node.config.listen_port,
    )


def print_route(I: Node, R1: Node, R2: Node, C: Node, tunnel_id: bytes) -> None:
    print()
    print("Маршрут туннеля:")
    print(
        f"  I  ({I.identity.node_id.hex()[:8]})  ->  "
        f"R1 ({R1.identity.node_id.hex()[:8]})  ->  "
        f"R2 ({R2.identity.node_id.hex()[:8]})  ->  "
        f"C  ({C.identity.node_id.hex()[:8]})"
    )
    print(f"  tunnel_id = {tunnel_id.hex()[:16]}")
    print()


def main() -> None:
    logging.basicConfig(level=logging.WARNING)
    with (
        tempfile.TemporaryDirectory() as dI,
        tempfile.TemporaryDirectory() as dR1,
        tempfile.TemporaryDirectory() as dR2,
        tempfile.TemporaryDirectory() as dC,
    ):
        pI, pR1, pR2, pC = (
            free_port(),
            free_port(),
            free_port(),
            free_port(),
        )
        I = Node(make_config(pI, Path(dI)))
        R1 = Node(make_config(pR1, Path(dR1)))
        R2 = Node(make_config(pR2, Path(dR2)))
        C = Node(make_config(pC, Path(dC)))
        for n in (I, R1, R2, C):
            n.start()
        try:
            time.sleep(0.3)
            # Топология: I знает R1 и R2; R1 знает R2; R2 знает C.
            I.ping(contact_for(R1))
            I.ping(contact_for(R2))
            R1.ping(contact_for(R2))
            R2.ping(contact_for(C))

            print("=" * 64)
            print("Интерактивная демонстрация доставки сообщения")
            print("=" * 64)
            print(f"I  (инициатор) : {I.identity.node_id.hex()[:16]}")
            print(f"R1 (релей 1)   : {R1.identity.node_id.hex()[:16]}")
            print(f"R2 (релей 2)   : {R2.identity.node_id.hex()[:16]}")
            print(f"C  (получатель): {C.identity.node_id.hex()[:16]}")
            print()
            print("Введите сообщение и нажмите Enter.")
            print("Пустая строка или 'exit' — выход.")
            print()

            receiver_contact = contact_for(C)
            while True:
                try:
                    text = input("I> ")
                except EOFError:
                    break
                if not text.strip():
                    break
                if text.strip().lower() in ("exit", "quit"):
                    break

                payload = text.encode("utf-8")
                payload_len = len(payload)

                build_res = I.build_tunnel(
                    receiver_contact,
                    max_hops=3,
                )
                if not build_res.success:
                    print(
                        f"[I] build_tunnel failed: "
                        f"{build_res.error}"
                    )
                    continue
                tunnel_id = build_res.tunnel_id
                print_route(I, R1, R2, C, tunnel_id)
                print(
                    f"[I] туннель построен: hops={build_res.hops} "
                    f"duration_ms={build_res.duration_ms}"
                )

                sent = I.send_message(
                    receiver_contact,
                    payload,
                    tunnel_id=tunnel_id,
                )
                if sent.delivered:
                    print(
                        f"[I] доставлено: tunnel="
                        f"{sent.tunnel_id.hex()[:8]} "
                        f"len={payload_len} байт "
                        f"duration_ms={sent.duration_ms} "
                        f"message_id={sent.message_id.hex()[:16]}"
                    )
                else:
                    print(
                        f"[I] НЕ доставлено: len={payload_len} байт "
                        f"error={sent.error}"
                    )

                time.sleep(0.3)
                hist = C.get_received_history()
                last = hist[-1] if hist else None
                if last is not None:
                    try:
                        got = last.payload.decode(
                            "utf-8", errors="replace"
                        )
                    except Exception:
                        got = repr(last.payload)
                    print(
                        f"[C] получено: from="
                        f"{last.sender_node_id.hex()[:8]} "
                        f"len={last.payload_len} байт "
                        f"message_id={last.message_id.hex()[:16]} "
                        f"text={got!r}"
                    )
                    print(
                        f"[проверка] message_id совпадает: "
                        f"{last.message_id == sent.message_id}"
                    )
                    print(
                        f"[проверка] длина совпадает: "
                        f"{last.payload_len == payload_len} "
                        f"({last.payload_len} байт)"
                    )
                else:
                    print("[проверка] C ничего не получил")
                print()
        finally:
            for n in (I, R1, R2, C):
                try:
                    n.stop()
                except Exception:
                    pass
            print("Узлы остановлены.")


if __name__ == "__main__":
    main()