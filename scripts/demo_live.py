from __future__ import annotations

import argparse
import logging
import secrets
import socket
import tempfile
import time
from pathlib import Path

from p2pnode.config import Config
from p2pnode.dht.iterative import find_value
from p2pnode.identity.node_id import node_record_key
from p2pnode.node.node import Node
from p2pnode.protocol.constants import PROTOCOL_VERSION
from p2pnode.protocol.messages import AppMessage, Contact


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
        ping_timeout_ms=500,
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


def safe_stop(node: Node) -> None:
    try:
        node.stop()
    except Exception:
        pass


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--n", type=int, default=6)
    p.add_argument("--scheme", choices=["star", "ring"], default="star")
    p.add_argument("--message", default="P2P: маяк 17")
    p.add_argument("--kill-relay", type=int, default=0)
    p.add_argument("--store-demo", action="store_true")
    p.add_argument("--kill-holder", type=int, default=0)
    p.add_argument("--repeat-replay", action="store_true")
    args = p.parse_args()
    logging.basicConfig(level=logging.WARNING)

    with tempfile.TemporaryDirectory() as root:
        root_p = Path(root)
        nodes = []
        for i in range(args.n):
            port = free_port()
            n = Node(make_config(port, root_p / f"n{i}"))
            n.start()
            nodes.append(n)
        try:
            time.sleep(0.4)
            if args.scheme == "star":
                for n in nodes[1:]:
                    n.join([f"127.0.0.1:{nodes[0].config.listen_port}"])
            else:
                for i in range(1, args.n):
                    nodes[i].join([f"127.0.0.1:{nodes[i-1].config.listen_port}"])
            time.sleep(0.4)

            I, C = nodes[0], nodes[-1]

            if args.store_demo:
                rec = I.build_signed_record()
                key = node_record_key(rec.node_id)
                res = I.put_record(key, rec)
                print(f"[store] acked={res.acked_count}/{res.required} success={res.success}")
                if args.kill_holder:
                    safe_stop(nodes[args.kill_holder])
                    time.sleep(0.2)
                    print(f"[kill_holder] stopped {args.kill_holder}")
                found = C.store.get(key) or find_value(C, key).record
                print(f"[find] found={found is not None}")

            print(f"[message] I -> C: {args.message!r}")
            sent = I.send_message(contact_for(C), args.message.encode("utf-8"))
            print(f"  delivered={sent.delivered} tunnel={sent.tunnel_id.hex()[:8]} len={sent.payload_len}")

            if args.kill_relay:
                safe_stop(nodes[args.kill_relay])
                time.sleep(0.2)
                print(f"[kill_relay] stopped {args.kill_relay}")
                t0 = time.monotonic()
                sent2 = I.send_message(contact_for(C), (args.message + " (after kill)").encode("utf-8"))
                print(f"  after_kill delivered={sent2.delivered} tunnel={sent2.tunnel_id.hex()[:8]} recovery_ms={int((time.monotonic()-t0)*1000)}")

            if args.repeat_replay:
                msg = AppMessage(
                    sender=I.local_contact(),
                    receiver=C.local_contact(),
                    message_id=secrets.token_bytes(16),
                    timestamp_ms=int(time.time() * 1000),
                    payload=b"replay-demo",
                )
                a1 = C.app_service.on_message(msg)
                a2 = C.app_service.on_message(msg)
                print(f"[replay] first={a1.delivered} second={a2.delivered} (ожидается True, False)")

            return 0
        finally:
            for n in nodes:
                safe_stop(n)
            print("Узлы остановлены.")


if __name__ == "__main__":
    raise SystemExit(main())