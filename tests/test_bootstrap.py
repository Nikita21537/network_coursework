from __future__ import annotations

import socket
import tempfile
import unittest
from pathlib import Path

from p2pnode.config import Config
from p2pnode.node.bootstrap import parse_peer
from p2pnode.node.node import Node
from p2pnode.protocol.constants import PROTOCOL_VERSION


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def _make_config(port: int, state_dir: Path, bootstrap=()) -> Config:
    return Config(
        node_state_dir=state_dir,
        listen_host="127.0.0.1",
        listen_port=port,
        bootstrap_peers=tuple(bootstrap),
        node_id_bits=256,
        k_bucket_size=3,
        alpha=3,
        connect_timeout_ms=1000,
        read_timeout_ms=2000,
        ping_timeout_ms=1000,
        max_frame_payload=65536,
        protocol_version=PROTOCOL_VERSION,
        log_level="INFO",
        tls_enabled=False,  # <-- Этап 1-3: без TLS
    )


class BootstrapTests(unittest.TestCase):
    def test_parse_peer_valid(self):
        host, port = parse_peer("127.0.0.1:9000")
        self.assertEqual(host, "127.0.0.1")
        self.assertEqual(port, 9000)

    def test_parse_peer_invalid(self):
        with self.assertRaises(ValueError):
            parse_peer("not-a-peer")
        with self.assertRaises(ValueError):
            parse_peer("127.0.0.1:not-a-number")
        with self.assertRaises(ValueError):
            parse_peer(":9000")
        with self.assertRaises(ValueError):
            parse_peer("127.0.0.1:0")
        with self.assertRaises(ValueError):
            parse_peer("127.0.0.1:70000")

    def test_t212_new_node_has_contact_after_join(self):
        with tempfile.TemporaryDirectory() as d1, \
                tempfile.TemporaryDirectory() as d2:
            p1, p2 = free_port(), free_port()
            seed = Node(_make_config(p1, Path(d1)))
            seed.start()
            try:
                other = Node(
                    _make_config(
                        p2,
                        Path(d2),
                        bootstrap=[f"127.0.0.1:{p1}"],
                    )
                )
                other.start()
                try:
                    result = other.join([f"127.0.0.1:{p1}"])
                    self.assertTrue(result.success)
                    self.assertGreater(len(other.routing), 0)
                finally:
                    other.stop()
            finally:
                seed.stop()

    def test_t214_lookup_works_without_bootstrap(self):
        with tempfile.TemporaryDirectory() as d1, \
                tempfile.TemporaryDirectory() as d2, \
                tempfile.TemporaryDirectory() as d3:
            p1, p2, p3 = free_port(), free_port(), free_port()
            n1 = Node(_make_config(p1, Path(d1)))
            n2 = Node(
                _make_config(p2, Path(d2), bootstrap=[f"127.0.0.1:{p1}"])
            )
            n3 = Node(
                _make_config(p3, Path(d3), bootstrap=[f"127.0.0.1:{p1}"])
            )
            n1.start(); n2.start(); n3.start()
            try:
                self.assertTrue(n2.join([f"127.0.0.1:{p1}"]).success)
                self.assertTrue(n3.join([f"127.0.0.1:{p1}"]).success)
                r2 = n2.join([f"127.0.0.1:{p3}"])
                self.assertTrue(r2.success)
            finally:
                n1.stop(); n2.stop(); n3.stop()