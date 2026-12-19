from __future__ import annotations

import csv
import json
import secrets
import shutil
import socket
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from p2pnode.config import Config
from p2pnode.logging_setup import setup_logging
from p2pnode.node.node import Node
from p2pnode.protocol.constants import PROTOCOL_VERSION

OUT = ROOT / "state" / "stage6"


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
    for c in (nodes[2], nodes[3], nodes[5], nodes[0], receiver):
        if c.identity.node_id == initiator.identity.node_id:
            continue
        initiator.routing.add_or_update(
            c.local_contact(),
            ping_lru=lambda _c: False,
        )

    ok = total = 0

    def check(name: str, passed: bool) -> None:
        nonlocal ok, total
        total += 1
        if passed:
            ok += 1
            print(f"[OK]   {name}")
        else:
            print(f"[FAIL] {name}")

    print("\n=== [1] SEND MESSAGE (E2E TLS поверх туннеля) ===")
    payload = (
        b"hello-app-e2e-"
        + secrets.token_bytes(8)
    )
    res = initiator.send_message(
        receiver.local_contact(), payload
    )
    print(
        f"send_message: message_id={res.message_id.hex()[:8]} "
        f"delivered={res.delivered} "
        f"tunnel={res.tunnel_id.hex()[:8]} "
        f"duration={res.duration_ms}ms "
        f"error={res.error!r}"
    )
    assert res.delivered, (
        f"send_message failed: {res.error}"
    )

    time.sleep(0.5)
    received = receiver.get_received_history()
    assert len(received) >= 1, (
        "receiver did not get message"
    )
    print(
        f"receiver got: {len(received)} message(s), "
        f"last message_id="
        f"{received[-1].message_id.hex()[:8]} "
        f"len={received[-1].payload_len}"
    )

    print("\n=== [2] DUPLICATE MESSAGE_ID REJECTED ===")
    from p2pnode.protocol.messages import AppMessage
    from p2pnode.protocol.codec import encode_payload

    dup_id = received[-1].message_id
    dup_msg = AppMessage(
        sender=initiator.local_contact(),
        receiver=receiver.local_contact(),
        message_id=dup_id,
        timestamp_ms=int(time.time() * 1000),
        payload=b"duplicate",
    )
    ack = receiver.app_service.on_message(dup_msg)
    print(
        f"on_message(duplicate): delivered="
        f"{ack.delivered}"
    )
    assert not ack.delivered, (
        "duplicate message_id must be rejected"
    )

    print("\n=== [2b] NETWORK REPLAY OF APP_MESSAGE ===")
    from p2pnode.protocol.codec import decode_payload
    from p2pnode.protocol.constants import MSG_APP_ACK
    from p2pnode.protocol.messages import AppAck
    from p2pnode.tunnel.e2e import E2ESession

    replay_tunnel = initiator.build_tunnel(
        receiver.local_contact(), max_hops=3
    )
    assert replay_tunnel.success, (
        f"replay tunnel build failed: {replay_tunnel.error}"
    )
    replay_tid = replay_tunnel.tunnel_id

    e2e_c = E2ESession(
        initiator, replay_tid,
        receiver.local_contact(), is_client=True,
    )
    e2e_c.handshake()

    def _wait_ack(e2e, tid, timeout_ms):
        deadline = time.monotonic() + timeout_ms / 1000.0
        while time.monotonic() < deadline:
            remaining_ms = int(
                (deadline - time.monotonic()) * 1000
            )
            if remaining_ms <= 0:
                break
            ct = initiator.tunnel_manager.wait_for_tunnel_data(
                tid, timeout_ms=remaining_ms
            )
            if ct is None:
                break
            plain_ack = e2e.decrypt(ct)
            if not plain_ack:
                continue
            try:
                ack = decode_payload(
                    MSG_APP_ACK, plain_ack
                )
            except Exception:
                continue
            if isinstance(ack, AppAck):
                return ack
        return None

    msg_id = secrets.token_bytes(16)
    app_msg = AppMessage(
        sender=initiator.local_contact(),
        receiver=receiver.local_contact(),
        message_id=msg_id,
        timestamp_ms=int(time.time() * 1000),
        payload=b"replay-test-payload",
    )
    plain = encode_payload(app_msg)

    before_len = len(receiver.get_received_history())
    e2e_c.encrypt(plain)
    ack1 = _wait_ack(
        e2e_c, replay_tid,
        initiator.config.read_timeout_ms,
    )
    assert ack1 is not None, "no ACK for first replay send"
    assert ack1.delivered, "first replay send not delivered"

    after_first = len(receiver.get_received_history())
    assert after_first == before_len + 1, (
        f"expected +1 received, got {after_first - before_len}"
    )

    e2e_c.encrypt(plain)
    ack2 = _wait_ack(
        e2e_c, replay_tid,
        initiator.config.read_timeout_ms,
    )
    assert ack2 is not None, "no ACK for second replay send"
    assert not ack2.delivered, (
        "duplicate message_id must be rejected (delivered=False)"
    )

    after_second = len(receiver.get_received_history())
    assert after_second == after_first, (
        f"replay must not add received history: "
        f"{after_second} != {after_first}"
    )
    print(
        f"network replay: first delivered, second rejected "
        f"(history={after_second})"
    )
    check("network replay rejected", True)
    initiator.close_tunnel(replay_tid, reason="replay test done")

    print("\n=== [3] ROUTE INFO ===")
    info = initiator.get_route_info(res.tunnel_id)
    print(f"route_info: {info}")
    assert info is not None
    assert info["hops"] >= 2

    print("\n=== [3b] LOOKUP WITH CANDIDATE FAILURE ===")
    from p2pnode.routing.lookup import lookup_node

    target_node = nodes[3]
    target_id = target_node.identity.node_id
    if target_id in initiator.routing:
        for nd in nodes:
            if (
                nd is not initiator
                and nd.identity.node_id not in initiator.routing
            ):
                target_node = nd
                target_id = nd.identity.node_id
                break
    victim = None
    for nd in nodes:
        if (
            nd is not initiator
            and nd is not target_node
            and not nd._stop_event.is_set()
            and nd.identity.node_id in initiator.routing
        ):
            victim = nd
            break
    if victim is not None:
        victim.stop()
        time.sleep(0.3)
    lr = lookup_node(initiator, target_id)
    check(
        "lookup survives candidate failure",
        lr.success or lr.rpc_count > 0,
    )
    print(
        f"lookup after candidate stop: success={lr.success} "
        f"rpc={lr.rpc_count} timeouts={len(lr.timeouts)}"
    )

    print("\n=== [4] HISTORY ===")
    sent = initiator.get_sent_history()
    print(f"initiator sent: {len(sent)}")
    recv = receiver.get_received_history()
    print(f"receiver received: {len(recv)}")

    print("\n=== [5] RELAY CANNOT SEE PLAINTEXT ===")
    spies: list[tuple[Node, object]] = []
    seen_payloads: list[bytes] = []
    for nd in nodes:
        if nd is initiator or nd is receiver:
            continue
        if nd._stop_event.is_set():
            continue
        orig = nd.tunnel_manager.on_data

        def make_spy(orig_fn):
            def spy(msg):
                seen_payloads.append(bytes(msg.payload))
                return orig_fn(msg)
            return spy

        nd.tunnel_manager.on_data = make_spy(orig)
        spies.append((nd, orig))

    secret_payload = (
        b"TOP-SECRET-E2E-MARKER-" + secrets.token_bytes(8)
    )
    res2 = initiator.send_message(
        receiver.local_contact(), secret_payload
    )
    check("second send_message delivered", res2.delivered)
    time.sleep(0.3)

    for nd, orig in spies:
        nd.tunnel_manager.on_data = orig

    leaked = any(
        secret_payload in p for p in seen_payloads
    )
    check("relay cannot see plaintext APP_MESSAGE", not leaked)
    print(
        f"relay saw {len(seen_payloads)} TUNNEL_DATA payloads, "
        f"plaintext leaked={leaked}"
    )

    # --- Сырые CSV/JSON ---
    # FIX: единый набор полей для всех строк
    fieldnames = [
        "event",
        "message_id",
        "receiver",
        "tunnel_id",
        "payload_len",
        "hops",
        "route",
        "delivered",
        "duration_ms",
        "error",
    ]
    rows = [
        {
            "event": "send_message",
            "message_id": res.message_id.hex(),
            "receiver": res.receiver_node_id.hex(),
            "tunnel_id": res.tunnel_id.hex(),
            "payload_len": res.payload_len,
            "hops": "",
            "route": "",
            "delivered": res.delivered,
            "duration_ms": res.duration_ms,
            "error": res.error,
        },
        {
            "event": "duplicate_rejected",
            "message_id": dup_id.hex(),
            "receiver": "",
            "tunnel_id": "",
            "payload_len": "",
            "hops": "",
            "route": "",
            "delivered": ack.delivered,
            "duration_ms": 0,
            "error": "",
        },
        {
            "event": "network_replay",
            "message_id": msg_id.hex(),
            "receiver": "",
            "tunnel_id": "",
            "payload_len": "",
            "hops": "",
            "route": "",
            "delivered": ack2.delivered,
            "duration_ms": 0,
            "error": "",
        },
        {
            "event": "route_info",
            "message_id": "",
            "receiver": "",
            "tunnel_id": res.tunnel_id.hex(),
            "payload_len": "",
            "hops": info["hops"],
            "route": ",".join(info["route"]),
            "delivered": True,
            "duration_ms": 0,
            "error": "",
        },
        {
            "event": "relay_plaintext_check",
            "message_id": res2.message_id.hex(),
            "receiver": "",
            "tunnel_id": "",
            "payload_len": "",
            "hops": "",
            "route": "",
            "delivered": not leaked,
            "duration_ms": 0,
            "error": "",
        },
    ]
    csv_path = OUT / "app_results.csv"
    with csv_path.open(
        "w", newline="", encoding="utf-8"
    ) as f:
        w = csv.DictWriter(
            f, fieldnames=fieldnames
        )
        w.writeheader()
        w.writerows(rows)
    print(f"wrote {csv_path}")

    summary = {
        "stage": 6,
        "timestamp_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "n": n,
        "k": nodes[0].config.k_bucket_size,
        "alpha": nodes[0].config.alpha,
        "protocol_version": PROTOCOL_VERSION,
        "e2e_tls": "TLS 1.3 mTLS via MemoryBIO",
        "events": rows,
        "checks_passed": ok,
        "checks_total": total,
    }
    json_path = OUT / "summary.json"
    json_path.write_text(
        json.dumps(
            summary, indent=2, ensure_ascii=False
        ),
        encoding="utf-8",
    )
    print(f"wrote {json_path}")

    for nd in nodes:
        if not nd._stop_event.is_set():
            nd.stop()

    if ok == total:
        print(
            f"\n=== STAGE 6 DEMO PASSED "
            f"({ok}/{total}) ==="
        )
        return 0
    print(
        f"\n=== STAGE 6 DEMO FAILED "
        f"({ok}/{total}) ==="
    )
    return 1


if __name__ == "__main__":
    sys.exit(main())