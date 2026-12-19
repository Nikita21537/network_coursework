from __future__ import annotations

import argparse
import csv
import json
import logging
import random
import socket
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path

from p2pnode.config import Config
from p2pnode.dht.iterative import (
    find_value,
    put_record,
)
from p2pnode.identity.node_id import node_record_key
from p2pnode.node.node import Node
from p2pnode.protocol.constants import PROTOCOL_VERSION
from p2pnode.protocol.messages import Contact
from p2pnode.routing.lookup import lookup_node

log = logging.getLogger(__name__)


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


@dataclass
class NodeHandle:
    index: int
    node: Node
    state_dir: Path
    port: int
    running: bool = True

    def contact(self) -> Contact:
        return Contact(
            node_id=self.node.identity.node_id,
            identity_algorithm=self.node.identity.algorithm,
            identity_public_key=self.node.identity.public_key,
            host="127.0.0.1",
            port=self.port,
        )


@dataclass
class ExperimentConfig:
    n_nodes: int = 12
    k_bucket_size: int = 3
    alpha: int = 3
    replication_factor: int = 3
    bootstrap_scheme: str = "star"
    tls_enabled: bool = False
    seed: int = 42
    state_root: Path | None = None


class Orchestrator:
    """Управляет N логическими узлами в одном процессе."""

    def __init__(self, cfg: ExperimentConfig) -> None:
        self.cfg = cfg
        self._tmp: tempfile.TemporaryDirectory | None = None
        if cfg.state_root is None:
            self._tmp = tempfile.TemporaryDirectory(
                prefix="p2p-exp-"
            )
            self._root = Path(self._tmp.name)
        else:
            self._root = Path(cfg.state_root)
            self._root.mkdir(parents=True, exist_ok=True)
        self.handles: list[NodeHandle] = []

    def _make_config(self, port: int, state_dir: Path) -> Config:
        return Config(
            node_state_dir=state_dir,
            listen_host="127.0.0.1",
            listen_port=port,
            bootstrap_peers=(),
            node_id_bits=256,
            k_bucket_size=self.cfg.k_bucket_size,
            alpha=self.cfg.alpha,
            connect_timeout_ms=1000,
            read_timeout_ms=3000,
            # FIX: короче тайм-аут ping — быстрее
            # перебор мёртвых кандидатов в build_tunnel.
            ping_timeout_ms=500,
            max_frame_payload=65536,
            protocol_version=PROTOCOL_VERSION,
            log_level="WARNING",
            tls_enabled=self.cfg.tls_enabled,
        )

    def start_all(self) -> None:
        for i in range(self.cfg.n_nodes):
            state_dir = self._root / f"node{i}"
            port = free_port()
            node = Node(self._make_config(port, state_dir))
            node.start()
            self.handles.append(
                NodeHandle(
                    index=i,
                    node=node,
                    state_dir=state_dir,
                    port=port,
                )
            )
        time.sleep(0.5)

    def stop_all(self) -> None:
        for h in self.handles:
            if h.running:
                try:
                    h.node.stop()
                except Exception:
                    pass
                h.running = False

    def cleanup(self) -> None:
        self.stop_all()
        if self._tmp is not None:
            self._tmp.cleanup()

    # ------------------------------------------------------------------
    # bootstrap
    # ------------------------------------------------------------------

    def bootstrap(self) -> None:
        scheme = self.cfg.bootstrap_scheme
        if scheme == "star":
            self._bootstrap_star()
        elif scheme == "ring":
            self._bootstrap_ring()
        else:
            raise ValueError(
                f"unknown bootstrap scheme: {scheme}"
            )
        time.sleep(0.5)

    def _bootstrap_star(self) -> None:
        seed = self.handles[0]
        seed_peer = f"127.0.0.1:{seed.port}"
        for h in self.handles[1:]:
            h.node.join([seed_peer])

    def _bootstrap_ring(self) -> None:
        for i in range(1, len(self.handles)):
            prev = self.handles[i - 1]
            peer = f"127.0.0.1:{prev.port}"
            self.handles[i].node.join([peer])

    def wait_for_convergence(
        self, timeout_s: float = 10.0
    ) -> bool:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            non_empty = sum(
                1
                for h in self.handles
                if h.running
                and len(h.node.routing) > 0
            )
            if non_empty >= 0.9 * len(self.handles):
                return True
            time.sleep(0.2)
        return False

    # ------------------------------------------------------------------
    # сценарии
    # ------------------------------------------------------------------

    def scenario_cold_convergence(self) -> dict:
        started = time.monotonic()
        self.start_all()
        self.bootstrap()
        converged = self.wait_for_convergence()
        rounds = []
        for r in range(2):
            t0 = time.monotonic()
            results = [
                lookup_node(h.node, h.node.identity.node_id)
                for h in self.handles
                if h.running
            ]
            duration = time.monotonic() - t0
            success = sum(
                1 for r_ in results if r_.success
            )
            rounds.append(
                {
                    "round": r,
                    "success_count": success,
                    "total": len(results),
                    "duration_ms": int(duration * 1000),
                }
            )
            time.sleep(0.5)
        return {
            "converged": converged,
            "rounds": rounds,
            "total_duration_ms": int(
                (time.monotonic() - started) * 1000
            ),
            "routing_sizes": [
                len(h.node.routing) for h in self.handles
            ],
        }

    def scenario_lookup_absent_target(
        self, n_queries: int = 30
    ) -> list[dict]:
        rng = random.Random(self.cfg.seed)
        records: list[dict] = []
        attempts = 0
        while (
            len(records) < n_queries
            and attempts < n_queries * 5
        ):
            attempts += 1
            initiator = rng.choice(self.handles)
            target = rng.choice(self.handles)
            if initiator.index == target.index:
                continue
            target_in_table = (
                target.node.identity.node_id
                in initiator.node.routing
            )
            if target_in_table:
                continue
            res = lookup_node(
                initiator.node,
                target.node.identity.node_id,
            )
            records.append(
                {
                    "query": len(records),
                    "initiator": initiator.index,
                    "target": target.index,
                    "success": res.success,
                    "rpc_count": res.rpc_count,
                    "iterations": res.iterations,
                    "timeouts": len(res.timeouts),
                    "duration_ms": res.duration_ms,
                    "closest_count": len(
                        res.closest_contacts
                    ),
                }
            )
        return records

    def scenario_store_find(
        self, n_queries: int = 30
    ) -> list[dict]:
        rng = random.Random(self.cfg.seed + 1)
        records: list[dict] = []
        for q in range(n_queries):
            owner = rng.choice(self.handles)
            if not owner.running:
                continue
            rec = owner.node.build_signed_record()
            key = node_record_key(rec.node_id)
            store_res = owner.node.put_record(key, rec)
            finder = rng.choice(
                [h for h in self.handles if h.running]
            )
            found = finder.node.store.get(key) is not None
            if not found:
                found = find_value(
                    finder.node, key
                ).success
            records.append(
                {
                    "query": q,
                    "owner": owner.index,
                    "finder": finder.index,
                    "store_acked": store_res.acked_count,
                    "store_required": store_res.required,
                    "store_success": store_res.success,
                    "find_success": bool(found),
                }
            )
        return records

    def scenario_store_with_holder_failure(
        self, n_injections: int = 5
    ) -> list[dict]:
        rng = random.Random(self.cfg.seed + 2)
        records: list[dict] = []
        for i in range(n_injections):
            alive = [h for h in self.handles if h.running]
            if len(alive) < 3:
                records.append(
                    {
                        "injection": i,
                        "store_success": False,
                        "holder_failed": None,
                        "find_after_failure": None,
                        "error": "too few alive nodes",
                    }
                )
                continue
            owner = rng.choice(alive)
            rec = owner.node.build_signed_record()
            key = node_record_key(rec.node_id)
            store_res = owner.node.put_record(key, rec)
            if not store_res.success:
                records.append(
                    {
                        "injection": i,
                        "store_success": False,
                        "holder_failed": None,
                        "find_after_failure": None,
                        "error": "store failed",
                    }
                )
                continue
            holders = [
                c
                for c in store_res.stored_at
                if c.node_id
                != owner.node.identity.node_id
            ]
            if not holders:
                records.append(
                    {
                        "injection": i,
                        "store_success": True,
                        "holder_failed": None,
                        "find_after_failure": None,
                        "error": "",
                    }
                )
                continue
            victim_contact = rng.choice(holders)
            victim = next(
                (
                    h
                    for h in self.handles
                    if h.node.identity.node_id
                    == victim_contact.node_id
                ),
                None,
            )
            if victim is not None and victim.running:
                victim.node.stop()
                victim.running = False
                time.sleep(0.2)
            remaining = [
                h for h in self.handles if h.running
            ]
            if not remaining:
                records.append(
                    {
                        "injection": i,
                        "store_success": True,
                        "holder_failed": victim.index
                        if victim
                        else None,
                        "find_after_failure": None,
                        "error": "no remaining nodes",
                    }
                )
                continue
            finder = rng.choice(remaining)
            found = find_value(
                finder.node, key
            ).success
            records.append(
                {
                    "injection": i,
                    "store_success": True,
                    "holder_failed": victim.index
                    if victim
                    else None,
                    "find_after_failure": bool(found),
                    "error": "",
                }
            )
        return records

    def scenario_bootstrap_down(
        self, n_queries: int = 10
    ) -> list[dict]:
        if self.cfg.bootstrap_scheme == "star":
            seed = self.handles[0]
            if seed.running:
                seed.node.stop()
                seed.running = False
                time.sleep(0.3)
        rng = random.Random(self.cfg.seed + 3)
        records: list[dict] = []
        alive = [h for h in self.handles if h.running]
        attempts = 0
        while (
            len(records) < n_queries
            and attempts < n_queries * 5
        ):
            attempts += 1
            if len(alive) < 2:
                break
            initiator = rng.choice(alive)
            target = rng.choice(alive)
            if initiator.index == target.index:
                continue
            res = lookup_node(
                initiator.node,
                target.node.identity.node_id,
            )
            records.append(
                {
                    "query": len(records),
                    "initiator": initiator.index,
                    "target": target.index,
                    "success": res.success,
                    "rpc_count": res.rpc_count,
                    "iterations": res.iterations,
                    "duration_ms": res.duration_ms,
                }
            )
        return records

    def scenario_tunnel_delivery(
        self, n_messages: int = 30
    ) -> list[dict]:
        """Построение туннеля и передача сообщения.

        FIX: мёртвые узлы передаются в
        exclude_node_ids, чтобы build_tunnel не
        тратил время на их ping.
        """
        rng = random.Random(self.cfg.seed + 4)
        records: list[dict] = []
        alive = [h for h in self.handles if h.running]
        if len(alive) < 4:
            log.warning(
                "tunnel_delivery: only %d alive nodes, "
                "skipping",
                len(alive),
            )
            return records
        dead_ids = {
            h.node.identity.node_id
            for h in self.handles
            if not h.running
        }
        for i in range(n_messages):
            initiator = rng.choice(alive)
            receiver = rng.choice(alive)
            if initiator.index == receiver.index:
                continue
            build_res = None
            build_ms = 0
            try:
                t0 = time.monotonic()
                build_res = initiator.node.build_tunnel(
                    receiver.contact(),
                    max_hops=3,
                    exclude_node_ids=dead_ids,
                )
                build_ms = int(
                    (time.monotonic() - t0) * 1000
                )
            except Exception as exc:  # noqa: BLE001
                log.debug(
                    "tunnel_delivery build failed: %s",
                    exc,
                )
                records.append(
                    {
                        "msg": i,
                        "initiator": initiator.index,
                        "receiver": receiver.index,
                        "build_success": False,
                        "hops": 0,
                        "build_ms": build_ms,
                        "send_success": False,
                        "send_ms": 0,
                        "error": f"build exception: {exc}",
                    }
                )
                continue
            if build_res is None or not build_res.success:
                records.append(
                    {
                        "msg": i,
                        "initiator": initiator.index,
                        "receiver": receiver.index,
                        "build_success": False,
                        "hops": 0,
                        "build_ms": build_ms,
                        "send_success": False,
                        "send_ms": 0,
                        "error": (
                            build_res.error
                            if build_res is not None
                            else "build returned None"
                        ),
                    }
                )
                continue
            payload = f"msg-{i}".encode()
            send_res = None
            send_ms = 0
            try:
                t1 = time.monotonic()
                send_res = initiator.node.send_via_tunnel(
                    build_res.tunnel_id,
                    payload,
                    rebuild_on_fail=False,
                )
                send_ms = int(
                    (time.monotonic() - t1) * 1000
                )
            except Exception as exc:  # noqa: BLE001
                log.debug(
                    "tunnel_delivery send failed: %s",
                    exc,
                )
                records.append(
                    {
                        "msg": i,
                        "initiator": initiator.index,
                        "receiver": receiver.index,
                        "build_success": True,
                        "hops": build_res.hops,
                        "build_ms": build_ms,
                        "send_success": False,
                        "send_ms": send_ms,
                        "error": f"send exception: {exc}",
                    }
                )
                continue
            records.append(
                {
                    "msg": i,
                    "initiator": initiator.index,
                    "receiver": receiver.index,
                    "build_success": True,
                    "hops": build_res.hops,
                    "build_ms": build_ms,
                    "send_success": (
                        send_res.success
                        if send_res is not None
                        else False
                    ),
                    "send_ms": send_ms,
                    "error": (
                        send_res.error
                        if send_res is not None
                        else "send returned None"
                    ),
                }
            )
        return records

    def scenario_tunnel_relay_failure(
        self, n_injections: int = 5
    ) -> list[dict]:
        """ТЗ §15.1 п.7: отказ активного ретранслятора
        и восстановление доставки."""
        rng = random.Random(self.cfg.seed + 5)
        records: list[dict] = []
        alive = [h for h in self.handles if h.running]
        if len(alive) < 4:
            return records
        dead_ids = {
            h.node.identity.node_id
            for h in self.handles
            if not h.running
        }
        for i in range(n_injections):
            initiator = rng.choice(alive)
            receiver = rng.choice(alive)
            if initiator.index == receiver.index:
                continue
            try:
                build_res = (
                    initiator.node.build_tunnel(
                        receiver.contact(),
                        max_hops=3,
                        exclude_node_ids=dead_ids,
                    )
                )
            except Exception as exc:  # noqa: BLE001
                records.append(
                    {
                        "injection": i,
                        "build_success": False,
                        "error": f"build: {exc}",
                    }
                )
                continue
            if not build_res.success:
                records.append(
                    {
                        "injection": i,
                        "build_success": False,
                        "error": build_res.error,
                    }
                )
                continue
            old_tid = build_res.tunnel_id
            try:
                first = (
                    initiator.node.send_via_tunnel(
                        old_tid,
                        b"before-failure",
                        rebuild_on_fail=False,
                    )
                )
            except Exception as exc:  # noqa: BLE001
                records.append(
                    {
                        "injection": i,
                        "build_success": True,
                        "first_send": False,
                        "error": f"first send: {exc}",
                    }
                )
                continue
            if not first.success:
                records.append(
                    {
                        "injection": i,
                        "build_success": True,
                        "first_send": False,
                        "error": first.error,
                    }
                )
                continue
            first_relay = build_res.route[0]
            victim = next(
                (
                    h
                    for h in self.handles
                    if h.node.identity.node_id
                    == first_relay.node_id
                ),
                None,
            )
            if victim is None or not victim.running:
                records.append(
                    {
                        "injection": i,
                        "build_success": True,
                        "first_send": True,
                        "victim_stopped": False,
                        "error": "victim not found",
                    }
                )
                continue
            victim.node.stop()
            victim.running = False
            dead_ids.add(
                victim.node.identity.node_id
            )
            time.sleep(0.2)
            t0 = time.monotonic()
            try:
                second = (
                    initiator.node.send_via_tunnel(
                        old_tid,
                        b"after-failure",
                        rebuild_on_fail=True,
                    )
                )
                recovery_ms = int(
                    (time.monotonic() - t0) * 1000
                )
            except Exception as exc:  # noqa: BLE001
                recovery_ms = int(
                    (time.monotonic() - t0) * 1000
                )
                records.append(
                    {
                        "injection": i,
                        "build_success": True,
                        "first_send": True,
                        "victim_stopped": True,
                        "second_send": False,
                        "recovery_ms": recovery_ms,
                        "error": f"second send: {exc}",
                    }
                )
                continue
            records.append(
                {
                    "injection": i,
                    "build_success": True,
                    "first_send": True,
                    "victim_stopped": True,
                    "second_send": bool(
                        second.success
                    ),
                    "recovery_ms": recovery_ms,
                    "new_tunnel_id_differs": (
                        second.tunnel_id != old_tid
                    ),
                    "error": second.error,
                }
            )
        return records


# ----------------------------------------------------------------------
# запись результатов
# ----------------------------------------------------------------------

def write_csv(
    path: Path, rows: list[dict]
) -> None:
    if not rows:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("", encoding="utf-8")
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    # FIX: объединяем ключи всех строк, чтобы
    # не падать на разнородных dict'ах.
    fieldnames: list[str] = []
    seen: set[str] = set()
    for row in rows:
        for key in row.keys():
            if key not in seen:
                seen.add(key)
                fieldnames.append(key)
    with path.open(
        "w", newline="", encoding="utf-8"
    ) as f:
        writer = csv.DictWriter(
            f, fieldnames=fieldnames
        )
        writer.writeheader()
        writer.writerows(rows)


def _agg(values: list[float]) -> dict:
    if not values:
        return {
            "count": 0,
            "min": None,
            "max": None,
            "mean": None,
            "median": None,
        }
    s = sorted(values)
    n = len(s)
    return {
        "count": n,
        "min": s[0],
        "max": s[-1],
        "mean": sum(s) / n,
        "median": (
            s[n // 2]
            if n % 2 == 1
            else (s[n // 2 - 1] + s[n // 2]) / 2
        ),
    }


def run_experiment(
    scheme: str,
    out_dir: Path,
    n_nodes: int = 12,
    seed: int = 42,
    tls_enabled: bool = False,
) -> dict:
    out_dir.mkdir(parents=True, exist_ok=True)
    cfg = ExperimentConfig(
        n_nodes=n_nodes,
        bootstrap_scheme=scheme,
        tls_enabled=tls_enabled,
        seed=seed,
    )
    orch = Orchestrator(cfg)
    summary: dict = {
        "scheme": scheme,
        "n_nodes": n_nodes,
        "seed": seed,
        "k_bucket_size": cfg.k_bucket_size,
        "alpha": cfg.alpha,
        "replication_factor": cfg.replication_factor,
        "tls_enabled": tls_enabled,
        "errors": [],
    }

    def _run(name: str, fn, *args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except Exception as exc:  # noqa: BLE001
            log.exception("scenario %s failed", name)
            summary["errors"].append(
                {"scenario": name, "error": str(exc)}
            )
            return None

    try:
        # 1. cold_convergence
        conv = _run(
            "cold_convergence",
            orch.scenario_cold_convergence,
        )
        if conv is not None:
            summary["cold_convergence"] = conv
            (out_dir / "cold_convergence.json").write_text(
                json.dumps(conv, indent=2),
                encoding="utf-8",
            )

        # 2. lookup_absent
        lookups = _run(
            "lookup_absent",
            orch.scenario_lookup_absent_target,
            30,
        )
        if lookups is not None:
            write_csv(
                out_dir / "lookup_absent.csv", lookups
            )
            summary["lookup_absent"] = {
                "total": len(lookups),
                "success": sum(
                    1 for r in lookups if r["success"]
                ),
                "rpc_count": _agg(
                    [r["rpc_count"] for r in lookups]
                ),
                "iterations": _agg(
                    [r["iterations"] for r in lookups]
                ),
                "duration_ms": _agg(
                    [r["duration_ms"] for r in lookups]
                ),
            }

        # 3. store_find
        store = _run(
            "store_find",
            orch.scenario_store_find,
            30,
        )
        if store is not None:
            write_csv(
                out_dir / "store_find.csv", store
            )
            summary["store_find"] = {
                "total": len(store),
                "store_success": sum(
                    1
                    for r in store
                    if r["store_success"]
                ),
                "find_success": sum(
                    1
                    for r in store
                    if r["find_success"]
                ),
                "store_acked": _agg(
                    [r["store_acked"] for r in store]
                ),
            }

        # 4. tunnel_relay_failure — ПОКА ВСЕ ЖИВЫ
        relay_fail = _run(
            "tunnel_relay_failure",
            orch.scenario_tunnel_relay_failure,
            5,
        )
        if relay_fail is not None:
            write_csv(
                out_dir / "tunnel_relay_failure.csv",
                relay_fail,
            )
            summary["tunnel_relay_failure"] = {
                "injections": len(relay_fail),
                "first_send": sum(
                    1
                    for r in relay_fail
                    if r.get("first_send")
                ),
                "victim_stopped": sum(
                    1
                    for r in relay_fail
                    if r.get("victim_stopped")
                ),
                "second_send": sum(
                    1
                    for r in relay_fail
                    if r.get("second_send")
                ),
                "recovery_ms": _agg(
                    [
                        r["recovery_ms"]
                        for r in relay_fail
                        if r.get("second_send")
                    ]
                ),
            }

        # 5. tunnel_delivery — пока живы
        # (часть могла быть остановлена в relay_failure)
        tunnels = _run(
            "tunnel_delivery",
            orch.scenario_tunnel_delivery,
            30,
        )
        if tunnels is not None:
            write_csv(
                out_dir / "tunnel_delivery.csv",
                tunnels,
            )
            summary["tunnel_delivery"] = {
                "total": len(tunnels),
                "build_success": sum(
                    1
                    for r in tunnels
                    if r["build_success"]
                ),
                "send_success": sum(
                    1
                    for r in tunnels
                    if r["send_success"]
                ),
                "build_ms": _agg(
                    [
                        r["build_ms"]
                        for r in tunnels
                        if r["build_success"]
                    ]
                ),
                "send_ms": _agg(
                    [
                        r["send_ms"]
                        for r in tunnels
                        if r["send_success"]
                    ]
                ),
            }

        # 6. holder_failure — останавливает узлы
        holder_fail = _run(
            "store_holder_failure",
            orch.scenario_store_with_holder_failure,
            5,
        )
        if holder_fail is not None:
            write_csv(
                out_dir / "store_holder_failure.csv",
                holder_fail,
            )
            summary["holder_failure"] = {
                "injections": len(holder_fail),
                "store_success": sum(
                    1
                    for r in holder_fail
                    if r.get("store_success")
                ),
                "find_after_failure": sum(
                    1
                    for r in holder_fail
                    if r.get("find_after_failure")
                ),
            }

        # 7. bootstrap_down — останавливает seed
        boot_down = _run(
            "bootstrap_down",
            orch.scenario_bootstrap_down,
            10,
        )
        if boot_down is not None:
            write_csv(
                out_dir / "bootstrap_down.csv",
                boot_down,
            )
            summary["bootstrap_down"] = {
                "queries": len(boot_down),
                "success": sum(
                    1
                    for r in boot_down
                    if r["success"]
                ),
                "rpc_count": _agg(
                    [r["rpc_count"] for r in boot_down]
                ),
                "iterations": _agg(
                    [r["iterations"] for r in boot_down]
                ),
                "duration_ms": _agg(
                    [r["duration_ms"] for r in boot_down]
                ),
            }
    finally:
        (out_dir / "summary.json").write_text(
            json.dumps(summary, indent=2),
            encoding="utf-8",
        )
        orch.cleanup()
    return summary


def main() -> int:
    logging.basicConfig(
        level=logging.WARNING,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    parser = argparse.ArgumentParser(
        prog="p2pnode-experiment",
        description="Оркестратор эксперимента P2P-оверлея",
    )
    parser.add_argument(
        "--scheme",
        choices=["star", "ring"],
        default="star",
    )
    parser.add_argument("--n", type=int, default=12)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument(
        "--tls",
        action="store_true",
        help="включить TLS 1.3 mTLS",
    )
    parser.add_argument(
        "--out",
        type=str,
        default="experiments/out",
    )
    args = parser.parse_args()
    out = (
        Path(args.out)
        / f"{args.scheme}_n{args.n}_seed{args.seed}"
    )
    summary = run_experiment(
        args.scheme,
        out,
        n_nodes=args.n,
        seed=args.seed,
        tls_enabled=args.tls,
    )
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())