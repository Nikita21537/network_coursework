from __future__ import annotations

import argparse
import dataclasses
import logging
import signal
import sys
import threading
import time
from pathlib import Path

from .config import Config
from .logging_setup import setup_logging
from .node.node import Node


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="p2pnode",
        description="Защищённая оверлейная P2P-сеть — узел",
    )
    parser.add_argument("--config", type=str, default=None)
    parser.add_argument("--port", type=int, default=None)
    parser.add_argument("--host", type=str, default=None)
    parser.add_argument(
        "--interactive",
        action="store_true",
        help="интерактивная консоль управления узлом",
    )
    return parser.parse_args()


def _find_contact(node: Node, prefix: str):
    """Ищет контакт по hex-префиксу NodeID."""
    prefix = prefix.lower().strip()
    for c in node.routing.all_contacts():
        if c.node_id.hex().startswith(prefix):
            return c
    return None


def _interactive_loop(node: Node, stop: threading.Event) -> None:
    print("=" * 64)
    print("Интерактивная консоль узла")
    print(f"NodeID: {node.identity.node_id.hex()}")
    print(f"Listen: {node.config.listen_host}:{node.config.listen_port}")
    print("=" * 64)
    print("Команды: peers, send <NodeID> <текст>, history,")
    print("         route <TunnelID>, status, exit")
    print()

    while not stop.is_set():
        try:
            line = input("overlay> ")
        except EOFError:
            break
        if not line.strip():
            continue
        parts = line.strip().split(maxsplit=2)
        cmd = parts[0].lower()

        if cmd in ("exit", "quit"):
            break

        if cmd == "help":
            print(
                "peers — известные контакты\n"
                "send <NodeID> <текст> — отправить сообщение\n"
                "history — история входящих\n"
                "route <TunnelID> — диагностика маршрута\n"
                "status — состояние узла\n"
                "exit — выход"
            )
            continue

        if cmd == "status":
            print(
                f"node_id={node.identity.node_id.hex()}\n"
                f"listen={node.config.listen_host}:{node.config.listen_port}\n"
                f"routing_size={len(node.routing)}\n"
                f"tunnels={len(node.tunnel_manager.list_tunnels())}"
            )
            continue

        if cmd == "peers":
            contacts = node.routing.all_contacts()
            if not contacts:
                print("  (пусто)")
            for c in contacts:
                print(
                    f"  {c.node_id.hex()}  {c.host}:{c.port}"
                )
            continue

        if cmd == "history":
            hist = node.get_received_history()
            if not hist:
                print("  (пусто)")
            for r in hist:
                try:
                    text = r.payload.decode(
                        "utf-8", errors="replace"
                    )
                except Exception:
                    text = repr(r.payload)
                print(
                    f"  from={r.sender_node_id.hex()[:8]} "
                    f"len={r.payload_len} "
                    f"message_id={r.message_id.hex()[:16]} "
                    f"text={text!r}"
                )
            continue

        if cmd == "route":
            if len(parts) < 2:
                print("usage: route <TunnelID>")
                continue
            tid_hex = parts[1].strip()
            try:
                tid = bytes.fromhex(tid_hex)
            except ValueError:
                print("неверный hex TunnelID")
                continue
            info = node.get_route_info(tid)
            if info is None:
                print("туннель не найден")
            else:
                print(
                    f"  tunnel_id={info['tunnel_id'][:16]} "
                    f"state={info['state']} hops={info['hops']}"
                )
                print(f"  route={info['route']}")
            continue

        if cmd == "send":
            if len(parts) < 3:
                print("usage: send <NodeID> <текст>")
                continue
            target_prefix = parts[1].strip()
            text = parts[2]
            contact = _find_contact(node, target_prefix)
            if contact is None:
                print(
                    f"контакт с NodeID, начинающимся на "
                    f"{target_prefix!r}, не найден"
                )
                continue
            payload = text.encode("utf-8")
            sent = node.send_message(contact, payload)
            if sent.delivered:
                print(
                    f"[I] delivered=True "
                    f"tunnel={sent.tunnel_id.hex()[:8]} "
                    f"len={len(payload)} "
                    f"message_id={sent.message_id.hex()[:16]}"
                )
            else:
                print(
                    f"[I] delivered=False "
                    f"len={len(payload)} "
                    f"error={sent.error!r}"
                )
            continue

        print(f"неизвестная команда: {cmd!r} (help — список)")


def main() -> int:
    args = parse_args()

    cfg = Config.load(args.config)
    overrides: dict = {}
    if args.port is not None:
        overrides["listen_port"] = args.port
    if args.host is not None:
        overrides["listen_host"] = args.host
    if overrides:
        cfg = dataclasses.replace(cfg, **overrides)

    logs_dir = Path(cfg.node_state_dir) / "logs"
    setup_logging(cfg.log_level, logs_dir)
    log = logging.getLogger("main")

    log.info(
        "starting node state_dir=%s listen=%s:%d",
        cfg.node_state_dir,
        cfg.listen_host,
        cfg.listen_port,
    )

    node = Node(cfg)
    node.start()

    if cfg.bootstrap_peers:
        log.info(
            "bootstrap peers configured: %s",
            list(cfg.bootstrap_peers),
        )
        try:
            result = node.join(cfg.bootstrap_peers)
            log.info(
                "bootstrap result: success=%s attempts=%d "
                "routing_size=%d",
                result.success,
                result.attempts,
                len(node.routing),
            )
        except Exception:  # noqa: BLE001
            log.exception(
                "bootstrap failed; continuing as a standalone node"
            )

    stopped = {"flag": False}

    def _on_signal(signum, _frame):  # noqa: ANN001
        if stopped["flag"]:
            return
        stopped["flag"] = True
        log.info("signal %d received, shutting down", signum)
        try:
            node.stop()
        finally:
            log.info("node stopped")

    signal.signal(signal.SIGINT, _on_signal)
    if hasattr(signal, "SIGTERM"):
        try:
            signal.signal(signal.SIGTERM, _on_signal)
        except (AttributeError, ValueError):
            pass
    if hasattr(signal, "SIGBREAK"):
        try:
            signal.signal(signal.SIGBREAK, _on_signal)
        except (AttributeError, ValueError):
            pass

    if args.interactive:
        stop = threading.Event()
        try:
            _interactive_loop(node, stop)
        finally:
            stop.set()
            _on_signal(0, None)
        return 0

    try:
        while not stopped["flag"]:
            time.sleep(0.5)
    except KeyboardInterrupt:
        _on_signal(signal.SIGINT, None)

    return 0


if __name__ == "__main__":
    sys.exit(main())