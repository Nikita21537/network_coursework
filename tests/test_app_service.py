from __future__ import annotations

import secrets
import socket
import time

import pytest

from p2pnode.config import Config
from p2pnode.node.node import Node
from p2pnode.protocol.constants import PROTOCOL_VERSION
from p2pnode.protocol.messages import AppMessage


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def _cfg(port, state):
    return Config(
        node_state_dir=state,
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
        log_level="WARNING",
        tls_enabled=False,
    )


@pytest.fixture()
def node(tmp_path):
    n = Node(_cfg(free_port(), tmp_path / "n"))
    n.start()
    yield n
    n.stop()


def test_duplicate_message_id_rejected(node):
    sender = node.local_contact()
    msg = AppMessage(
        sender=sender,
        receiver=node.local_contact(),
        message_id=secrets.token_bytes(16),
        timestamp_ms=int(time.time() * 1000),
        payload=b"x",
    )
    ack1 = node.app_service.on_message(msg)
    assert ack1.delivered is True
    ack2 = node.app_service.on_message(msg)
    assert ack2.delivered is False


def test_wrong_receiver_rejected(node, tmp_path):
    other = Node(_cfg(free_port(), tmp_path / "other"))
    msg = AppMessage(
        sender=node.local_contact(),
        receiver=other.local_contact(),
        message_id=secrets.token_bytes(16),
        timestamp_ms=int(time.time() * 1000),
        payload=b"x",
    )
    ack = node.app_service.on_message(msg)
    assert ack.delivered is False


def test_history_persists(node):
    msg = AppMessage(
        sender=node.local_contact(),
        receiver=node.local_contact(),
        message_id=secrets.token_bytes(16),
        timestamp_ms=int(time.time() * 1000),
        payload=b"x",
    )
    node.app_service.on_message(msg)
    assert len(node.app_service.get_received_history()) == 1
    history_file = node.config.node_state_dir / "app_history.json"
    assert history_file.exists()