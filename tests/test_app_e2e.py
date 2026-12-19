from __future__ import annotations

import socket
import tempfile
import time
import unittest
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


def _make_config(
    port: int, state_dir: Path, tls: bool = True
) -> Config:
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
        log_level="INFO",
        tls_enabled=tls,
    )


def _contact_for(node: Node) -> Contact:
    return Contact(
        node_id=node.identity.node_id,
        identity_algorithm=node.identity.algorithm,
        identity_public_key=node.identity.public_key,
        host="127.0.0.1",
        port=node.config.listen_port,
    )


class AppMessageE2ETests(unittest.TestCase):
    def test_send_message_delivered_with_tls(
        self,
    ) -> None:
        """Полный send_message: I -> R1 -> R2 -> C
        с TLS и E2E."""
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
            I = Node(_make_config(pI, Path(dI)))
            R1 = Node(_make_config(pR1, Path(dR1)))
            R2 = Node(_make_config(pR2, Path(dR2)))
            C = Node(_make_config(pC, Path(dC)))
            for n in (I, R1, R2, C):
                n.start()
            try:
                time.sleep(0.3)

                # I знает R1 и R2; R1 знает R2; R2 знает C.
                I.ping(_contact_for(R1))
                I.ping(_contact_for(R2))
                R1.ping(_contact_for(R2))
                R2.ping(_contact_for(C))

                # Явно строим маршрут I -> R1 -> R2 -> C,
                # чтобы send_message не зависел от
                # случайного выбора релеев.
                from p2pnode.tunnel.state import (
                    TunnelRoute,
                )

                route = TunnelRoute(
                    relays=(
                        _contact_for(R1),
                        _contact_for(R2),
                    ),
                    receiver=_contact_for(C),
                )
                import secrets

                tunnel_id = secrets.token_bytes(16)
                from p2pnode.protocol.messages import (
                    TunnelBuild,
                    TunnelBuildOk,
                )

                build_msg = TunnelBuild(
                    sender=I.local_contact(),
                    tunnel_id=tunnel_id,
                    route=route.full_chain,
                    max_hops=4,
                    ttl_ms=60_000,
                    originator=I.local_contact(),
                )
                resp = I.send_request(
                    route.full_chain[0],
                    build_msg,
                    timeout_ms=3000,
                )
                self.assertIsInstance(
                    resp, TunnelBuildOk
                )
                self.assertTrue(resp.accepted)

                # Регистрируем туннель у инициатора.
                from p2pnode.tunnel.state import (
                    Tunnel,
                    TunnelState,
                )

                now = int(time.time() * 1000)
                I.tunnel_manager._tunnels[
                    tunnel_id
                ] = Tunnel(
                    tunnel_id=tunnel_id,
                    route=route,
                    state=TunnelState.ACTIVE,
                    created_at_ms=now,
                    expires_at_ms=now + 60_000,
                )

                sent = I.send_message(
                    _contact_for(C),
                    b"hello-e2e",
                    tunnel_id=tunnel_id,
                )
                self.assertTrue(
                    sent.delivered,
                    f"not delivered: {sent.error}",
                )

                # Проверяем, что C получил сообщение.
                received = (
                    C.app_service.get_received_history()
                )
                self.assertEqual(len(received), 1)
                self.assertEqual(
                    received[0].payload_len,
                    len(b"hello-e2e"),
                )
                self.assertEqual(
                    received[0].sender_node_id,
                    I.identity.node_id,
                )
            finally:
                for n in (I, R1, R2, C):
                    n.stop()


if __name__ == "__main__":
    unittest.main()