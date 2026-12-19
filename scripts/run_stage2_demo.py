from __future__ import annotations

import argparse
import csv
import json
import os
import shutil
import socket
import sys
import time
from pathlib import Path
from statistics import mean, median

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from p2pnode.config import Config
from p2pnode.logging_setup import setup_logging
from p2pnode.node.node import Node
from p2pnode.protocol.constants import PROTOCOL_VERSION
from p2pnode.routing.lookup import lookup_node

OUT_ROOT = ROOT / "state" / "stage2"


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def clean_dir(p: Path) -> None:
    if p.exists():
        shutil.rmtree(p, ignore_errors=True)
    p.mkdir(parents=True, exist_ok=True)


def make_config(
    port: int, state_dir: Path, bootstrap: list[str]
) -> Config:
    return Config(
        node_state_dir=state_dir,
        listen_host="127.0.0.1",
        listen_port=port,
        bootstrap_peers=tuple(bootstrap),
        node_id_bits=256,
        k_bucket_size=3,
        alpha=3,
        connect_timeout_ms=2000,
        read_timeout_ms=3000,
        ping_timeout_ms=3000,
        max_frame_payload=65536,
        protocol_version=PROTOCOL_VERSION,
        log_level="INFO",
        # FIX: этап 2 не требует TLS
        tls_enabled=False,
    )


def start_node(
    name: str, port: int, state_dir: Path, bootstrap: list[str]
) -> Node:
    state_dir.mkdir(parents=True, exist_ok=True)
    cfg = make_config(port, state_dir, bootstrap)
    node = Node(cfg)
    node.start()
    return node


def dump_routing(node: Node, path: Path) -> None:
    snap = node.routing.snapshot()
    payload = {
        "node_id": node.identity.node_id.hex(),
        "listen": f"{node.config.listen_host}:{node.config.listen_port}",
        "total_contacts": len(node.routing),
        "buckets": snap,
    }
    path.write_text(
        json.dumps(payload, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )


def run_scheme(scheme: str) -> dict:
    print(f"\n========== scheme={scheme} ==========")
    out_dir = OUT_ROOT / scheme
    clean_dir(out_dir)

    n = 12
    ports = [free_port() for _ in range(n)]
    nodes: list[Node] = []
    bootstrap: list[list[str]] = [[] for _ in range(n)]

    for i in range(n):
        if i == 0:
            bootstrap[i] = []
        elif scheme == "star":
            bootstrap[i] = [f"127.0.0.1:{ports[0]}"]
        elif scheme == "ring":
            bootstrap[i] = [f"127.0.0.1:{ports[i - 1]}"]
        else:
            raise ValueError(scheme)

    for i in range(n):
        name = f"{scheme}-n{i}"
        state = out_dir / name
        node = start_node(
            name,
            ports[i],
            state,
            bootstrap[i] if i > 0 else [],
        )
        nodes.append(node)
        print(f"  started {name} port={ports[i]}")

    time.sleep(1.5)

    for i in range(1, n):
        result = nodes[i].join(bootstrap[i])
        if not result.success:
            print(f"  ERROR: {scheme}-n{i} bootstrap failed")
            for node in nodes:
                node.stop()
            raise RuntimeError(
                f"bootstrap failed for {scheme}-n{i}"
            )

    time.sleep(3.0)

    for i, node in enumerate(nodes):
        name = f"{scheme}-n{i}"
        path = out_dir / f"routing_{name}.json"
        dump_routing(node, path)
        print(
            f"  dump routing: {path.name} "
            f"size={len(node.routing)}"
        )

    sizes = [len(node.routing) for node in nodes]
    print(f"  routing sizes: {sizes}")
    if max(sizes) >= n - 1:
        print(
            f"  WARNING: some node knows all {n-1} peers — "
            f"DHT is degenerate"
        )

    pairs = []
    for i, ini in enumerate(nodes):
        for j, tgt in enumerate(nodes):
            if i == j:
                continue
            if tgt.identity.node_id not in ini.routing:
                pairs.append((i, j))
    print(
        f"  candidate pairs (target not in initiator): {len(pairs)}"
    )
    if len(pairs) < 30:
        print(
            f"  WARNING: only {len(pairs)} pairs (< 30 required by "
            f"TZ §6); increase N or document deviation"
        )
    pairs = pairs[:30]

    results = []
    for k, (i, j) in enumerate(pairs, 1):
        ini = nodes[i]
        tgt = nodes[j]
        target_id = tgt.identity.node_id
        res = lookup_node(
            ini, target_id, alpha=ini.config.alpha
        )
        asked_ids = {
            nid
            for iter_ids in res.asked_per_iteration
            for nid in iter_ids
        }
        intermediate_used = any(
            nid != ini.identity.node_id and nid != target_id
            for nid in asked_ids
        )
        rec = {
            "scheme": scheme,
            "lookup_idx": k,
            # FIX: lookup_id и журнал по итерациям
            "lookup_id": res.lookup_id,
            "initiator": f"{scheme}-n{i}",
            "target": f"{scheme}-n{j}",
            "target_in_initiator_before": False,
            "target_found": res.success,
            "rpc_count": res.rpc_count,
            "iterations": res.iterations,
            "timeouts": len(res.timeouts),
            "duration_ms": res.duration_ms,
            "intermediate_used": intermediate_used,
            "asked_per_iteration": "|".join(
                ",".join(nid.hex()[:8] for nid in iter_ids)
                for iter_ids in res.asked_per_iteration
            ),
            "closest_contacts": ",".join(
                c.node_id.hex()[:8]
                for c in res.closest_contacts
            ),
        }
        results.append(rec)
        print(
            f"  lookup {k:>2}: {ini.identity.short_id}→"
            f"{tgt.identity.short_id} "
            f"found={res.success} rpc={res.rpc_count} "
            f"iters={res.iterations} inter={intermediate_used}"
        )

    csv_path = out_dir / f"lookups_{scheme}.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        if results:
            writer = csv.DictWriter(
                f, fieldnames=list(results[0].keys())
            )
            writer.writeheader()
            writer.writerows(results)
        else:
            f.write("no_lookups\n")
    print(f"  wrote {csv_path}")

    if results:
        durations = [r["duration_ms"] for r in results]
        rpcs = [r["rpc_count"] for r in results]
        print(
            f"  LOOKUP STATS: n={len(results)} "
            f"duration_ms(min={min(durations)}, "
            f"max={max(durations)}, "
            f"median={median(durations):.1f}, "
            f"mean={mean(durations):.1f}), "
            f"rpc(min={min(rpcs)}, max={max(rpcs)}, "
            f"mean={mean(rpcs):.1f})"
        )

    print(f"  stopping seed {scheme}-n0 (bootstrap)")
    nodes[0].stop()
    time.sleep(0.5)

    post_ini = None
    for i in range(1, n):
        if nodes[i]._stop_event.is_set():
            continue
        live = [
            c
            for c in nodes[i].routing.all_contacts()
            if c.node_id != nodes[0].identity.node_id
        ]
        if live:
            post_ini = i
            break

    if post_ini is None:
        print(
            "  ERROR: no node with live contacts after seed stop"
        )
        post_success = False
        post_before = False
    else:
        tgt_id = nodes[3].identity.node_id
        if post_ini == 3:
            tgt_id = nodes[2].identity.node_id
        before = tgt_id in nodes[post_ini].routing
        post = lookup_node(
            nodes[post_ini],
            tgt_id,
            alpha=nodes[post_ini].config.alpha,
        )
        print(
            f"  post-bootstrap lookup n{post_ini}→target: "
            f"target_before={before} found={post.success} "
            f"rpc={post.rpc_count}"
        )
        post_success = post.success
        post_before = before

    for i in range(1, n):
        nodes[i].stop()

    return {
        "scheme": scheme,
        "n": n,
        "k": nodes[0].config.k_bucket_size,
        "routing_sizes": sizes,
        "candidate_pairs": len(pairs),
        "lookups": results,
        "post_bootstrap_lookup_found": post_success,
        "post_bootstrap_target_before": post_before,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--scheme",
        choices=["star", "ring", "both"],
        default="both",
    )
    args = parser.parse_args()

    OUT_ROOT.mkdir(parents=True, exist_ok=True)
    setup_logging("INFO", OUT_ROOT / "logs")

    schemes = (
        ["star", "ring"]
        if args.scheme == "both"
        else [args.scheme]
    )
    summaries = []
    for scheme in schemes:
        summaries.append(run_scheme(scheme))

    summary_path = OUT_ROOT / "summary.json"
    summary_path.write_text(
        json.dumps(summaries, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )
    print(f"\nSummary written to {summary_path}")

    all_ok = True
    for s in summaries:
        scheme = s["scheme"]
        n = s["n"]
        sizes = s["routing_sizes"]

        if any(x >= n - 1 for x in sizes):
            print(
                f"  ERROR [{scheme}]: node knows all {n-1} "
                f"peers — full registry detected, DHT is "
                f"degenerate (TZ §6 violated)"
            )
            all_ok = False

        less_than_all = sum(
            1 for x in sizes if x < n - 1
        )
        if less_than_all < 0.8 * n:
            print(
                f"  ERROR [{scheme}]: only {less_than_all}/{n} "
                f"nodes have < N-1 contacts (TZ §6 requires "
                f">=80%)"
            )
            all_ok = False

        if len(s["lookups"]) < 30:
            print(
                f"  WARNING [{scheme}]: only "
                f"{len(s['lookups'])} lookups (< 30 required "
                f"by TZ §6); increase N or document deviation"
            )

        found = sum(
            1 for l in s["lookups"] if l["target_found"]
        )
        total = len(s["lookups"])
        if total > 0 and found < 0.8 * total:
            print(
                f"  ERROR [{scheme}]: only {found}/{total} "
                f"lookups succeeded (TZ §6 requires >=80%)"
            )
            all_ok = False

        no_inter = sum(
            1
            for l in s["lookups"]
            if not l["intermediate_used"]
        )
        if no_inter > 0:
            print(
                f"  ERROR [{scheme}]: {no_inter} lookups "
                f"without intermediate node (TZ §6 requires "
                f"intermediate)"
            )
            all_ok = False

        if not s["post_bootstrap_lookup_found"]:
            print(
                f"  ERROR [{scheme}]: post-bootstrap lookup "
                f"failed"
            )
            all_ok = False

    if all_ok:
        print("\n=== STAGE 2 DEMO PASSED ===")
        return 0
    else:
        print(
            "\n=== STAGE 2 DEMO COMPLETED WITH ERRORS ==="
        )
        return 1


if __name__ == "__main__":
    sys.exit(main())