from __future__ import annotations

import secrets
import shutil
import socket
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from p2pnode.config import Config
from p2pnode.logging_setup import setup_logging
from p2pnode.node.node import Node
from p2pnode.protocol.constants import PROTOCOL_VERSION

OUT = ROOT / "state" / "stage5"


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def clean(p: Path) -> None:
    if p.exists():
        shutil.rmtree(p, ignore_errors=True)
    p.mkdir(parents=True, exist_ok=True)


def make_config(
    port: int, state: Path, bootstrap: list[str]
) -> Config:
    return Config(
        node_state_dir=state,
        listen_host="127.0.0.1",
        listen_port=port,
        bootstrap_peers=tuple(bootstrap),
        node_id_bits=256,
        k_bucket_size=5,
        alpha=3,
        connect_timeout_ms=2000,
        read_timeout_ms=3000,
        ping_timeout_ms=3000,
        max_frame_payload=65536,
        protocol_version=PROTOCOL_VERSION,
        log_level="INFO",
        record_ttl_ms=180_000,
        republish_interval_s=60.0,
    )


def start(
    name: str,
    port: int,
    state: Path,
    bootstrap: list[str],
) -> Node:
    state.mkdir(parents=True, exist_ok=True)
    node = Node(make_config(port, state, bootstrap))
    node.start()
    return node


def main() -> int:
    clean(OUT)
    setup_logging("INFO", OUT / "logs")

    n = 6
    ports = [free_port() for _ in range(n)]
    nodes: list[Node] = []
    for i in range(n):
        bs = (
            [f"127.0.0.1:{ports[0]}"]
            if i > 0
            else []
        )
        nodes.append(
            start(
                f"n{i}",
                ports[i],
                OUT / f"n{i}",
                bs,
            )
        )
    time.sleep(1.0)
    for i in range(1, n):
        r = nodes[i].join(
            [f"127.0.0.1:{ports[0]}"]
        )
        if not r.success:
            print(f"bootstrap failed n{i}")
            return 1
    time.sleep(2.0)

    initiator = nodes[1]
    receiver = nodes[4]
    relay_a = nodes[2]
    relay_b = nodes[3]
    spare = nodes[5]
    seed = nodes[0]

    # FIX: добавляем в routing initiator'а всех кандидатов
    for c in (
        relay_a,
        relay_b,
        spare,
        seed,
        receiver,
    ):
        if c.identity.node_id == initiator.identity.node_id:
            continue
        initiator.routing.add_or_update(
            c.local_contact(),
            ping_lru=lambda _c: False,
        )

    print("\n=== [1] BUILD TUNNEL ===")
    # FIX: max_hops=3 → 2 ретранслятора + получатель.
    # Чтобы после отказа одного ретранслятора осталось
    # минимум 2 живых кандидата (seed, spare) для
    # перестроения.
    res = initiator.build_tunnel(
        receiver.local_contact(), max_hops=3
    )
    print(
        f"build_tunnel: success={res.success} "
        f"tunnel_id={res.tunnel_id.hex()[:8]} "
        f"hops={res.hops} "
        f"route={[c.node_id.hex()[:8] for c in res.route]} "
        f"duration={res.duration_ms}ms"
    )
    assert res.success, (
        f"build_tunnel failed: {res.error}"
    )
    assert res.hops >= 2, (
        f"need >=2 relays, got {res.hops}"
    )

    print("\n=== [2] SEND VIA TUNNEL ===")
    payload = (
        b"hello-through-tunnel-"
        + secrets.token_bytes(8)
    )
    send_res = initiator.send_via_tunnel(
        res.tunnel_id, payload
    )
    print(
        f"send_via_tunnel: success={send_res.success} "
        f"seq={send_res.seq} hops={send_res.hops} "
        f"duration={send_res.duration_ms}ms"
    )
    assert send_res.success, (
        f"send_via_tunnel failed: {send_res.error}"
    )

    time.sleep(0.5)
    delivered = getattr(
        receiver, "_last_delivered", None
    )
    assert delivered is not None, (
        "receiver did not get payload"
    )
    assert delivered["payload"] == payload, (
        "payload mismatch"
    )
    print(
        f"receiver got payload: seq={delivered['seq']} "
        f"len={len(delivered['payload'])}"
    )

    print("\n=== [3] RELAY FAILURE + REBUILD ===")
    stopped_relay = None
    for c in res.route[:-1]:
        for nd in nodes:
            if nd.identity.node_id == c.node_id:
                stopped_relay = nd
                break
        if stopped_relay:
            break
    assert stopped_relay is not None, (
        "no relay to stop"
    )
    print(
        f"stopping relay "
        f"{stopped_relay.identity.short_id}"
    )
    stopped_relay.stop()
    time.sleep(0.5)

    payload2 = (
        b"after-relay-failure-"
        + secrets.token_bytes(8)
    )
    send_res2 = initiator.send_via_tunnel(
        res.tunnel_id, payload2
    )
    print(
        f"send_via_tunnel after failure: "
        f"success={send_res2.success} "
        f"seq={send_res2.seq} hops={send_res2.hops} "
        f"duration={send_res2.duration_ms}ms "
        f"error={send_res2.error!r}"
    )
    assert send_res2.success, (
        f"rebuild+send failed: {send_res2.error}"
    )
    assert send_res2.tunnel_id != res.tunnel_id, (
        "tunnel_id did not change after rebuild"
    )
    print(
        f"rebuilt: old_tunnel={res.tunnel_id.hex()[:8]} "
        f"new_tunnel="
        f"{send_res2.tunnel_id.hex()[:8]}"
    )

    time.sleep(0.5)
    delivered2 = getattr(
        receiver, "_last_delivered", None
    )
    assert delivered2 is not None
    assert delivered2["payload"] == payload2
    print(
        f"receiver got payload2: "
        f"seq={delivered2['seq']} "
        f"len={len(delivered2['payload'])}"
    )

    print("\n=== [4] CLOSE TUNNEL ===")
    closed = initiator.close_tunnel(
        send_res2.tunnel_id, reason="demo end"
    )
    print(f"close_tunnel: {closed}")

    for nd in nodes:
        if not nd._stop_event.is_set():
            nd.stop()
    print("\n=== STAGE 5 DEMO PASSED ===")
    return 0


if __name__ == "__main__":
    sys.exit(main())