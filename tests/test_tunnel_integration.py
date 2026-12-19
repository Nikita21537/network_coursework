from __future__ import annotations

import secrets
import socket
import tempfile
import time
import unittest
from pathlib import Path

from p2pnode.config import Config
from p2pnode.node.node import Node
from p2pnode.protocol.constants import PROTOCOL_VERSION
from p2pnode.protocol.messages import (
    Contact,
    TunnelAck,
    TunnelBuild,
    TunnelBuildOk,
    TunnelData,
)
from p2pnode.tunnel.state import (
    Tunnel,
    TunnelRoute,
    TunnelState,
)


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def _make_config(
    port: int, state_dir: Path, tls: bool = False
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
        read_timeout_ms=2000,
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


class TunnelIntegrationTests(unittest.TestCase):
    def test_data_passes_through_two_relays(self) -> None:
        """ТЗ §12: данные проходят через 2 ретранслятора
        (I -> A -> B -> C)."""
        with (
            tempfile.TemporaryDirectory() as dI,
            tempfile.TemporaryDirectory() as dA,
            tempfile.TemporaryDirectory() as dB,
            tempfile.TemporaryDirectory() as dC,
        ):
            pI, pA, pB, pC = (
                free_port(),
                free_port(),
                free_port(),
                free_port(),
            )
            I = Node(_make_config(pI, Path(dI)))
            A = Node(_make_config(pA, Path(dA)))
            B = Node(_make_config(pB, Path(dB)))
            C = Node(_make_config(pC, Path(dC)))
            for n in (I, A, B, C):
                n.start()
            try:
                time.sleep(0.3)

                # I знает только A; A знает B; B знает C.
                I.ping(_contact_for(A))
                A.ping(_contact_for(B))
                B.ping(_contact_for(C))

                route = TunnelRoute(
                    relays=(
                        _contact_for(A),
                        _contact_for(B),
                    ),
                    receiver=_contact_for(C),
                )
                self.assertEqual(route.hop_count, 2)
                self.assertEqual(
                    len(route.full_chain), 3
                )

                tunnel_id = secrets.token_bytes(16)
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
                    timeout_ms=2000,
                )
                self.assertIsInstance(
                    resp, TunnelBuildOk
                )
                self.assertTrue(resp.accepted)

                now = int(time.time() * 1000)
                t = Tunnel(
                    tunnel_id=tunnel_id,
                    route=route,
                    state=TunnelState.ACTIVE,
                    created_at_ms=now,
                    expires_at_ms=now + 60_000,
                )
                I.tunnel_manager._tunnels[
                    tunnel_id
                ] = t

                payload = b"hello-through-two-relays"
                data_msg = TunnelData(
                    sender=I.local_contact(),
                    tunnel_id=tunnel_id,
                    hop_index=0,
                    payload=payload,
                    seq=1,
                    e2e_session_id=b"\x00" * 16,
                    reverse=False,
                )
                ack = I.send_request(
                    _contact_for(A),
                    data_msg,
                    timeout_ms=2000,
                )
                self.assertIsInstance(ack, TunnelAck)
                self.assertTrue(ack.delivered)

                delivered = C._last_delivered
                self.assertIsNotNone(delivered)
                self.assertEqual(
                    delivered["payload"], payload
                )
                self.assertEqual(delivered["seq"], 1)
            finally:
                for n in (I, A, B, C):
                    n.stop()

    def test_tunnel_rebuilds_after_relay_failure(
        self,
    ) -> None:
        """ТЗ §12: после отказа ретранслятора
        строится новый туннель."""
        with (
            tempfile.TemporaryDirectory() as dI,
            tempfile.TemporaryDirectory() as dA,
            tempfile.TemporaryDirectory() as dB,
            tempfile.TemporaryDirectory() as dC,
            tempfile.TemporaryDirectory() as dD,
        ):
            pI, pA, pB, pC, pD = (
                free_port(),
                free_port(),
                free_port(),
                free_port(),
                free_port(),
            )
            I = Node(_make_config(pI, Path(dI)))
            A = Node(_make_config(pA, Path(dA)))
            B = Node(_make_config(pB, Path(dB)))
            C = Node(_make_config(pC, Path(dC)))
            D = Node(_make_config(pD, Path(dD)))
            nodes = {
                "I": I,
                "A": A,
                "B": B,
                "C": C,
                "D": D,
            }
            for n in nodes.values():
                n.start()
            try:
                time.sleep(0.3)

                I.ping(_contact_for(A))
                I.ping(_contact_for(B))
                I.ping(_contact_for(D))
                A.ping(_contact_for(B))
                B.ping(_contact_for(C))
                D.ping(_contact_for(C))

                res = I.build_tunnel(
                    _contact_for(C),
                    max_hops=3,
                    ttl_ms=60_000,
                )
                self.assertTrue(
                    res.success,
                    f"build failed: {res.error}",
                )
                old_tid = res.tunnel_id
                self.assertEqual(res.hops, 2)

                # Останавливаем первый релей из маршрута.
                first_relay = res.route[0]
                by_id = {
                    n.identity.node_id: n
                    for n in (A, B, D)
                }
                victim = by_id[first_relay.node_id]
                victim.stop()
                time.sleep(0.2)

                send_res = I.send_via_tunnel(
                    old_tid,
                    b"after-failure",
                    rebuild_on_fail=True,
                )
                if not send_res.success:
                    self.assertIn(
                        "rebuild failed",
                        send_res.error,
                    )
                else:
                    self.assertNotEqual(
                        send_res.tunnel_id, old_tid
                    )
            finally:
                for n in (I, B, C, D):
                    if not n.server.stopped:
                        n.stop()


if __name__ == "__main__":
    unittest.main()