from __future__ import annotations

import time
from dataclasses import dataclass, field
from enum import Enum

from ..protocol.messages import Contact


class TunnelState(str, Enum):
    BUILDING = "BUILDING"
    ACTIVE = "ACTIVE"
    DEGRADED = "DEGRADED"
    CLOSING = "CLOSING"
    DEAD = "DEAD"


@dataclass(frozen=True)
class TunnelRoute:

    relays: tuple[Contact, ...]
    receiver: Contact

    def __post_init__(self) -> None:
        if not self.receiver:
            raise ValueError("receiver is required")
        # ТЗ §12: отсутствие повторяющихся узлов и петель
        ids = [c.node_id for c in self.relays]
        ids.append(self.receiver.node_id)
        if len(ids) != len(set(ids)):
            raise ValueError("route contains duplicate nodes")

    @property
    def full_chain(self) -> tuple[Contact, ...]:
        """Ретрансляторы + получатель (без инициатора)."""
        return self.relays + (self.receiver,)

    @property
    def hop_count(self) -> int:
        """Число ретрансляторов (не считая получателя)."""
        return len(self.relays)


@dataclass
class Tunnel:
    tunnel_id: bytes
    route: TunnelRoute
    state: TunnelState = TunnelState.BUILDING
    created_at_ms: int = 0
    expires_at_ms: int = 0
    seq_counter: int = 0
    acks: dict[int, bool] = field(default_factory=dict)
    last_error: str = ""
    rebuild_count: int = 0

    def __post_init__(self) -> None:
        if len(self.tunnel_id) != 16:
            raise ValueError("tunnel_id must be 16 bytes")
        if self.created_at_ms == 0:
            self.created_at_ms = int(time.time() * 1000)

    def next_seq(self) -> int:
        self.seq_counter += 1
        return self.seq_counter

    def is_expired(self, now_ms: int | None = None) -> bool:
        if self.expires_at_ms <= 0:
            return False
        now = now_ms if now_ms is not None else int(time.time() * 1000)
        return now >= self.expires_at_ms