from __future__ import annotations

import csv
import json
import secrets
import shutil
import socket
import statistics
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

OUT = ROOT / "state" / "stage5_experiment"

N = 12
# FIX: K=10 для эксперимента с 5 отказами (ТЗ §15.3);
# отклонение от §5 (k=3) документировано в записке
K = 10
ALPHA = 3
R = 3
N_MESSAGES = 30
N_FAILURES = 5
MIN_RELAYS = 2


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
        k_bucket_size=K,
        alpha=ALPHA,
        replication_factor=R,
        connect_timeout_ms=2000,
        read_timeout_ms=3000,
        ping_timeout_ms=3000,
        max_frame_payload=65536,
        protocol_version=PROTOCOL_VERSION,
        log_level="WARNING",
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


def find_node_by_id(
    nodes: list[Node], node_id: bytes
) -> Node | None:
    for nd in nodes:
        if nd.identity.node_id == node_id:
            return nd
    return None


def main() -> int:
    clean(OUT)
    setup_logging("WARNING", OUT / "logs")

    started_at = datetime.now(timezone.utc)
    seed_int = 7

    ports = [free_port() for _ in range(N)]
    nodes: list[Node] = []
    for i in range(N):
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
    time.sleep(1.5)

    for i in range(1, N):
        r = nodes[i].join([f"127.0.0.1:{ports[0]}"])
        if not r.success:
            print(f"bootstrap failed n{i}")
            return 1
    time.sleep(3.0)

    initiator = nodes[1]
    receiver = nodes[2]

    for nd in nodes:
        if nd.identity.node_id in (
            initiator.identity.node_id,
            receiver.identity.node_id,
        ):
            continue
        initiator.routing.add_or_update(
            nd.local_contact(),
            ping_lru=lambda _c: False,
        )

    # --- [1] BUILD TUNNEL ---
    build_res = initiator.build_tunnel(
        receiver.local_contact(), max_hops=3
    )
    assert build_res.success, (
        f"build_tunnel failed: {build_res.error}"
    )
    assert build_res.hops >= MIN_RELAYS
    tunnel_id = build_res.tunnel_id
    print(
        f"[build] tunnel={tunnel_id.hex()[:8]} "
        f"hops={build_res.hops} "
        f"route={[c.node_id.hex()[:8] for c in build_res.route]}"
    )

    # --- [2] 30 передач по активному туннелю ---
    send_rows: list[dict] = []
    send_started = time.monotonic()
    for i in range(1, N_MESSAGES + 1):
        payload = (
            f"msg-{i}-".encode()
            + secrets.token_bytes(8)
        )
        res = initiator.send_via_tunnel(
            tunnel_id,
            payload,
            rebuild_on_fail=False,
        )
        time.sleep(0.1)
        delivered = getattr(receiver, "_last_delivered", None)
        delivered_ok = (
            delivered is not None
            and delivered.get("payload") == payload
        )
        send_rows.append(
            {
                "phase": "steady",
                "idx": i,
                "tunnel_id": res.tunnel_id.hex(),
                "seq": res.seq,
                "success": res.success,
                "delivered": delivered_ok,
                "hops": res.hops,
                "duration_ms": res.duration_ms,
                "error": res.error,
            }
        )
        if not res.success:
            print(
                f"  [steady] msg {i} failed: "
                f"{res.error}"
            )
        elif not delivered_ok:
            print(
                f"  [steady] msg {i} ACKed but not delivered"
            )
    send_total_ms = int(
        (time.monotonic() - send_started) * 1000
    )
    print(
        f"[steady] {len(send_rows)} messages, "
        f"total={send_total_ms}ms"
    )

    # --- [3] 5 инъекций отказа ретранслятора ---
    failure_rows: list[dict] = []
    for inj in range(1, N_FAILURES + 1):
        current = initiator.get_tunnel_state(tunnel_id)
        if current is None:
            print(
                f"  [failure {inj}] no current tunnel"
            )
            break
        relay_contact = None
        stopped_node = None
        for c in current.route.relays:
            nd = find_node_by_id(nodes, c.node_id)
            if (
                nd is not None
                and not nd._stop_event.is_set()
            ):
                relay_contact = c
                stopped_node = nd
                break
        if relay_contact is None:
            print(
                f"  [failure {inj}] no live relay to stop"
            )
            break
        stopped_id = stopped_node.identity.node_id
        print(
            f"  [failure {inj}] stopping relay "
            f"{stopped_id.hex()[:8]}"
        )
        stopped_node.stop()
        time.sleep(0.5)

        payload = (
            f"after-failure-{inj}-".encode()
            + secrets.token_bytes(8)
        )
        res = initiator.send_via_tunnel(
            tunnel_id,
            payload,
            rebuild_on_fail=True,
        )
        time.sleep(0.1)
        delivered = getattr(receiver, "_last_delivered", None)
        delivered_ok = (
            delivered is not None
            and delivered.get("payload") == payload
        )
        failure_rows.append(
            {
                "phase": "failure",
                "idx": inj,
                "stopped_relay": stopped_id.hex(),
                "tunnel_id": res.tunnel_id.hex(),
                "seq": res.seq,
                "success": res.success,
                "delivered": delivered_ok,
                "hops": res.hops,
                "duration_ms": res.duration_ms,
                "error": res.error,
                "rebuilt": res.tunnel_id != tunnel_id,
            }
        )
        if res.success:
            tunnel_id = res.tunnel_id
            print(
                f"  [failure {inj}] rebuilt "
                f"tunnel={tunnel_id.hex()[:8]} "
                f"hops={res.hops} "
                f"duration={res.duration_ms}ms"
            )
            if not delivered_ok:
                print(
                    f"  [failure {inj}] ACKed but not delivered"
                )
        else:
            print(
                f"  [failure {inj}] rebuild failed: "
                f"{res.error}"
            )

    # --- [4] Статистика ---
    def stats(values: list[float]) -> dict:
        if not values:
            return {
                "n": 0,
                "min": None,
                "max": None,
                "median": None,
                "mean": None,
            }
        return {
            "n": len(values),
            "min": min(values),
            "max": max(values),
            "median": statistics.median(values),
            "mean": statistics.mean(values),
        }

    steady_durations = [
        r["duration_ms"]
        for r in send_rows
        if r["success"]
    ]
    failure_durations = [
        r["duration_ms"]
        for r in failure_rows
        if r["success"]
    ]
    steady_stats = stats(steady_durations)
    failure_stats = stats(failure_durations)
    steady_success = sum(
        1 for r in send_rows if r["success"]
    )
    failure_success = sum(
        1 for r in failure_rows if r["success"]
    )
    steady_delivered = sum(
        1 for r in send_rows if r.get("delivered")
    )
    failure_delivered = sum(
        1 for r in failure_rows if r.get("delivered")
    )

    # --- [5] Сырые CSV/JSON ---
    all_rows = send_rows + failure_rows
    csv_path = OUT / "messages.csv"
    with csv_path.open(
        "w", newline="", encoding="utf-8"
    ) as f:
        if all_rows:
            fieldnames = [
                "phase",
                "idx",
                "tunnel_id",
                "seq",
                "success",
                "delivered",
                "hops",
                "duration_ms",
                "error",
                "stopped_relay",
                "rebuilt",
            ]
            w = csv.DictWriter(
                f,
                fieldnames=fieldnames,
                extrasaction="ignore",
            )
            w.writeheader()
            for row in all_rows:
                full = {
                    k: row.get(k, "")
                    for k in fieldnames
                }
                w.writerow(full)
    print(f"wrote {csv_path}")

    summary = {
        "stage": 5,
        "experiment": "tunnel_volume",
        "timestamp_utc": (
            datetime.now(timezone.utc).isoformat()
        ),
        "started_at_utc": started_at.isoformat(),
        "seed": seed_int,
        "n": N,
        "k": K,
        "alpha": ALPHA,
        "replication_factor": R,
        "protocol_version": PROTOCOL_VERSION,
        "connect_timeout_ms": (
            nodes[0].config.connect_timeout_ms
        ),
        "read_timeout_ms": (
            nodes[0].config.read_timeout_ms
        ),
        "ping_timeout_ms": (
            nodes[0].config.ping_timeout_ms
        ),
        "max_frame_payload": (
            nodes[0].config.max_frame_payload
        ),
        "bootstrap_scheme": "star",
        "relays_min": MIN_RELAYS,
        "n_messages": N_MESSAGES,
        "n_failures": N_FAILURES,
        "note": (
            "K=10 для эксперимента с 5 отказами "
            "(ТЗ §15.3); отклонение от §5 (k=3) "
            "документировано в записке"
        ),
        "steady": {
            "n": len(send_rows),
            "success": steady_success,
            "delivered": steady_delivered,
            "duration_ms": steady_stats,
            "total_ms": send_total_ms,
        },
        "failure": {
            "n": len(failure_rows),
            "success": failure_success,
            "delivered": failure_delivered,
            "duration_ms": failure_stats,
        },
        "build": {
            "tunnel_id": build_res.tunnel_id.hex(),
            "hops": build_res.hops,
            "duration_ms": build_res.duration_ms,
            "route": [
                c.node_id.hex()
                for c in build_res.route
            ],
        },
    }
    json_path = OUT / "summary.json"
    json_path.write_text(
        json.dumps(
            summary, indent=2, ensure_ascii=False
        ),
        encoding="utf-8",
    )
    print(f"wrote {json_path}")

    # --- [6] Итоговые проверки ---
    all_ok = True
    if steady_success < N_MESSAGES:
        print(
            f"WARNING: steady success "
            f"{steady_success}/{N_MESSAGES}"
        )
        all_ok = False
    if failure_success < N_FAILURES:
        print(
            f"WARNING: failure success "
            f"{failure_success}/{N_FAILURES}"
        )
        all_ok = False
    if steady_delivered < N_MESSAGES:
        print(
            f"WARNING: steady delivered "
            f"{steady_delivered}/{N_MESSAGES}"
        )
        all_ok = False
    if failure_delivered < N_FAILURES:
        print(
            f"WARNING: failure delivered "
            f"{failure_delivered}/{N_FAILURES}"
        )
        all_ok = False
    if len(failure_rows) < N_FAILURES:
        print(
            f"WARNING: only {len(failure_rows)} "
            f"failure injections"
        )
        all_ok = False

    for nd in nodes:
        if not nd._stop_event.is_set():
            nd.stop()

    if all_ok:
        print("\n=== STAGE 5 EXPERIMENT PASSED ===")
        return 0
    print(
        "\n=== STAGE 5 EXPERIMENT COMPLETED WITH WARNINGS ==="
    )
    return 1


if __name__ == "__main__":
    sys.exit(main())