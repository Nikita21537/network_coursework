from __future__ import annotations

import time

import pytest

from p2pnode.identity.node_id import Identity
from p2pnode.protocol.messages import Contact
from p2pnode.tunnel.state import Tunnel, TunnelRoute, TunnelState


@pytest.fixture()
def contacts(tmp_path):
    out = []
    for i in range(4):
        ident = Identity.load_or_create(tmp_path / f"n{i}")
        out.append(Contact(
            node_id=ident.node_id,
            identity_algorithm=ident.algorithm,
            identity_public_key=ident.public_key,
            host="127.0.0.1",
            port=9000 + i,
        ))
    return out


def test_route_no_duplicates_ok(contacts):
    r = TunnelRoute(relays=(contacts[0], contacts[1]), receiver=contacts[2])
    assert r.hop_count == 2
    assert len(r.full_chain) == 3


def test_route_duplicate_relay_rejected(contacts):
    with pytest.raises(ValueError):
        TunnelRoute(relays=(contacts[0], contacts[0]), receiver=contacts[1])


def test_route_relay_equals_receiver_rejected(contacts):
    with pytest.raises(ValueError):
        TunnelRoute(relays=(contacts[0], contacts[1]), receiver=contacts[1])


def test_tunnel_next_seq_increments(contacts):
    r = TunnelRoute(relays=(contacts[0],), receiver=contacts[1])
    t = Tunnel(tunnel_id=b"\x01" * 16, route=r)
    assert t.next_seq() == 1
    assert t.next_seq() == 2
    assert t.seq_counter == 2


def test_tunnel_state_transitions(contacts):
    r = TunnelRoute(relays=(contacts[0],), receiver=contacts[1])
    t = Tunnel(tunnel_id=b"\x02" * 16, route=r)
    assert t.state == TunnelState.BUILDING
    t.state = TunnelState.ACTIVE
    assert t.state == TunnelState.ACTIVE
    t.state = TunnelState.DEGRADED
    assert t.state == TunnelState.DEGRADED
    t.state = TunnelState.DEAD
    assert t.state == TunnelState.DEAD


def test_tunnel_is_expired(contacts):
    r = TunnelRoute(relays=(contacts[0],), receiver=contacts[1])
    now = int(time.time() * 1000)
    t = Tunnel(tunnel_id=b"\x03" * 16, route=r, created_at_ms=now, expires_at_ms=now - 1)
    assert t.is_expired(now_ms=now)