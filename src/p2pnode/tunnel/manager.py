from __future__ import annotations

import logging
import queue
import secrets
import threading
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING

from ..protocol.messages import (
    Contact,
    TunnelAck,
    TunnelBuild,
    TunnelBuildFail,
    TunnelBuildOk,
    TunnelClose,
    TunnelData,
)
from .state import Tunnel, TunnelRoute, TunnelState

if TYPE_CHECKING:
    from ..node.node import Node

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class BuildTunnelResult:
    tunnel_id: bytes
    success: bool
    route: tuple[Contact, ...]
    hops: int
    duration_ms: int
    error: str = ""


@dataclass(frozen=True)
class SendResult:
    tunnel_id: bytes
    seq: int
    success: bool
    duration_ms: int
    hops: int
    error: str = ""


class TunnelManager:
    """Управление туннелями (ТЗ §12, упрощённый уровень)."""

    MIN_RELAYS = 2

    def __init__(self, node: "Node") -> None:
        self._node = node
        self._lock = threading.RLock()
        self._tunnels: dict[bytes, Tunnel] = {}
        self._incoming: dict[bytes, dict] = {}
        self._dead_relays: set[bytes] = set()
        self._rx_queues: dict[
            bytes, queue.Queue
        ] = {}

    # ------------------------------------------------------------------
    # E2E: приём TUNNEL_DATA
    # ------------------------------------------------------------------

    def _get_rx_queue(
        self, tunnel_id: bytes
    ) -> queue.Queue:
        with self._lock:
            q = self._rx_queues.get(tunnel_id)
            if q is None:
                q = queue.Queue()
                self._rx_queues[tunnel_id] = q
            return q

    def wait_for_tunnel_data(
        self,
        tunnel_id: bytes,
        timeout_ms: int = 3000,
    ) -> bytes | None:
        q = self._get_rx_queue(tunnel_id)
        try:
            return q.get(
                timeout=timeout_ms / 1000.0
            )
        except queue.Empty:
            return None

    def _put_tunnel_data(
        self, tunnel_id: bytes, payload: bytes
    ) -> None:
        q = self._get_rx_queue(tunnel_id)
        q.put(payload)

    # ------------------------------------------------------------------
    # исходящие операции (вперёд)
    # ------------------------------------------------------------------

    def build_tunnel(
        self,
        receiver: Contact,
        max_hops: int = 4,
        ttl_ms: int = 120_000,
        exclude_node_ids: set[bytes] | None = None,
    ) -> BuildTunnelResult:
        started = time.monotonic()
        exclude = set(exclude_node_ids or set())
        exclude.add(self._node.identity.node_id)
        exclude.add(receiver.node_id)
        exclude.update(self._dead_relays)

        k = max(
            self.MIN_RELAYS + 1,
            self._node.config.k_bucket_size,
        )
        candidates = self._node.routing.find_closest(
            receiver.node_id, limit=k * 3
        )
        relays: list[Contact] = []
        for c in candidates:
            if c.node_id in exclude:
                continue
            if not self._node._send_ping_only(c):
                log.info(
                    "build_tunnel: candidate %s is dead, "
                    "skip",
                    c.node_id.hex()[:8],
                )
                self._dead_relays.add(c.node_id)
                continue
            relays.append(c)
            if len(relays) >= max(
                self.MIN_RELAYS, max_hops - 1
            ):
                break

        if len(relays) < self.MIN_RELAYS:
            return BuildTunnelResult(
                tunnel_id=b"\x00" * 16,
                success=False,
                route=(),
                hops=0,
                duration_ms=int(
                    (time.monotonic() - started) * 1000
                ),
                error=(
                    f"not enough relays: need "
                    f"{self.MIN_RELAYS}, have "
                    f"{len(relays)}"
                ),
            )

        relays = relays[: max(1, max_hops - 1)]
        route = TunnelRoute(
            relays=tuple(relays), receiver=receiver
        )
        tunnel_id = secrets.token_bytes(16)
        now = int(time.time() * 1000)
        tunnel = Tunnel(
            tunnel_id=tunnel_id,
            route=route,
            state=TunnelState.BUILDING,
            created_at_ms=now,
            expires_at_ms=now + ttl_ms,
        )
        with self._lock:
            self._tunnels[tunnel_id] = tunnel

        full_chain = route.full_chain
        msg = TunnelBuild(
            sender=self._node.local_contact(),
            tunnel_id=tunnel_id,
            route=full_chain,
            max_hops=max_hops,
            ttl_ms=ttl_ms,
            originator=self._node.local_contact(),
        )
        try:
            resp = self._node.send_request(
                full_chain[0],
                msg,
                timeout_ms=(
                    self._node.config.read_timeout_ms
                ),
            )
        except Exception as exc:
            log.warning(
                "build_tunnel: send to relay0 failed: %s",
                exc,
            )
            with self._lock:
                tunnel.state = TunnelState.DEAD
                tunnel.last_error = str(exc)
            return BuildTunnelResult(
                tunnel_id=tunnel_id,
                success=False,
                route=full_chain,
                hops=len(relays),
                duration_ms=int(
                    (time.monotonic() - started) * 1000
                ),
                error=str(exc),
            )

        if isinstance(resp, TunnelBuildFail):
            with self._lock:
                tunnel.state = TunnelState.DEAD
                tunnel.last_error = resp.reason
            return BuildTunnelResult(
                tunnel_id=tunnel_id,
                success=False,
                route=full_chain,
                hops=len(relays),
                duration_ms=int(
                    (time.monotonic() - started) * 1000
                ),
                error=resp.reason,
            )
        if not isinstance(resp, TunnelBuildOk):
            with self._lock:
                tunnel.state = TunnelState.DEAD
                tunnel.last_error = (
                    f"unexpected response "
                    f"{type(resp).__name__}"
                )
            return BuildTunnelResult(
                tunnel_id=tunnel_id,
                success=False,
                route=full_chain,
                hops=len(relays),
                duration_ms=int(
                    (time.monotonic() - started) * 1000
                ),
                error=(
                    f"unexpected response "
                    f"{type(resp).__name__}"
                ),
            )
        with self._lock:
            tunnel.state = TunnelState.ACTIVE
        log.info(
            "build_tunnel: tunnel_id=%s ACTIVE hops=%d "
            "route=%s",
            tunnel_id.hex()[:8],
            len(relays),
            [c.node_id.hex()[:8] for c in full_chain],
        )
        return BuildTunnelResult(
            tunnel_id=tunnel_id,
            success=True,
            route=full_chain,
            hops=len(relays),
            duration_ms=int(
                (time.monotonic() - started) * 1000
            ),
        )

    def send_via_tunnel(
        self,
        tunnel_id: bytes,
        payload: bytes,
        e2e_session_id: bytes | None = None,
        timeout_ms: int | None = None,
        rebuild_on_fail: bool = True,
    ) -> SendResult:
        started = time.monotonic()
        with self._lock:
            tunnel = self._tunnels.get(tunnel_id)
        if tunnel is None:
            return SendResult(
                tunnel_id=tunnel_id,
                seq=-1,
                success=False,
                duration_ms=0,
                hops=0,
                error="unknown tunnel_id",
            )
        if tunnel.state == TunnelState.DEAD:
            if rebuild_on_fail:
                return self._rebuild_and_send(
                    tunnel, payload, e2e_session_id, started
                )
            return SendResult(
                tunnel_id=tunnel_id,
                seq=-1,
                success=False,
                duration_ms=0,
                hops=tunnel.route.hop_count,
                error="tunnel is DEAD",
            )
        if tunnel.state not in (
            TunnelState.ACTIVE,
            TunnelState.DEGRADED,
        ):
            return SendResult(
                tunnel_id=tunnel_id,
                seq=-1,
                success=False,
                duration_ms=0,
                hops=tunnel.route.hop_count,
                error=f"tunnel state={tunnel.state.value}",
            )
        if tunnel.is_expired():
            with self._lock:
                tunnel.state = TunnelState.DEAD
            if rebuild_on_fail:
                return self._rebuild_and_send(
                    tunnel, payload, e2e_session_id, started
                )
            return SendResult(
                tunnel_id=tunnel_id,
                seq=-1,
                success=False,
                duration_ms=0,
                hops=tunnel.route.hop_count,
                error="tunnel expired",
            )

        seq = tunnel.next_seq()
        sid = (
            e2e_session_id
            if e2e_session_id is not None
            else b"\x00" * 16
        )
        full_chain = tunnel.route.full_chain
        msg = TunnelData(
            sender=self._node.local_contact(),
            tunnel_id=tunnel_id,
            hop_index=0,
            payload=payload,
            seq=seq,
            e2e_session_id=sid,
            reverse=False,
        )
        try:
            resp = self._node.send_request(
                full_chain[0],
                msg,
                timeout_ms=(
                    timeout_ms
                    or self._node.config.read_timeout_ms
                ),
            )
        except Exception as exc:
            log.warning(
                "send_via_tunnel: relay0 failed: %s", exc
            )
            with self._lock:
                tunnel.state = TunnelState.DEGRADED
                tunnel.last_error = str(exc)
            if rebuild_on_fail:
                return self._rebuild_and_send(
                    tunnel, payload, e2e_session_id, started
                )
            return SendResult(
                tunnel_id=tunnel_id,
                seq=seq,
                success=False,
                duration_ms=int(
                    (time.monotonic() - started) * 1000
                ),
                hops=tunnel.route.hop_count,
                error=str(exc),
            )

        if isinstance(resp, TunnelAck) and resp.delivered:
            with self._lock:
                tunnel.acks[seq] = True
            log.info(
                "send_via_tunnel: tunnel_id=%s seq=%d "
                "delivered",
                tunnel_id.hex()[:8],
                seq,
            )
            return SendResult(
                tunnel_id=tunnel_id,
                seq=seq,
                success=True,
                duration_ms=int(
                    (time.monotonic() - started) * 1000
                ),
                hops=tunnel.route.hop_count,
            )
        with self._lock:
            tunnel.state = TunnelState.DEGRADED
            tunnel.last_error = (
                f"no ack: {type(resp).__name__}"
            )
        if rebuild_on_fail:
            return self._rebuild_and_send(
                tunnel, payload, e2e_session_id, started
            )
        return SendResult(
            tunnel_id=tunnel_id,
            seq=seq,
            success=False,
            duration_ms=int(
                (time.monotonic() - started) * 1000
            ),
            hops=tunnel.route.hop_count,
            error=f"no ack: {type(resp).__name__}",
        )

    def _rebuild_and_send(
        self,
        old_tunnel: Tunnel,
        payload: bytes,
        e2e_session_id: bytes | None,
        started: float,
    ) -> SendResult:
        exclude = {
            c.node_id for c in old_tunnel.route.relays
        }
        exclude.add(old_tunnel.route.receiver.node_id)
        # FIX: не добавляем всех релеев старого
        # туннеля в _dead_relays навсегда — иначе
        # после нескольких rebuild'ов пул живых
        # кандидатов исчерпывается. _dead_relays
        # пополняется только в build_tunnel при
        # _send_ping_only == False (реально мёртвые).
        exclude.update(self._dead_relays)
        new_res = self.build_tunnel(
            old_tunnel.route.receiver,
            max_hops=max(
                2, old_tunnel.route.hop_count + 1
            ),
            ttl_ms=max(
                60_000,
                old_tunnel.expires_at_ms
                - int(time.time() * 1000),
            ),
            exclude_node_ids=exclude,
        )
        if not new_res.success:
            return SendResult(
                tunnel_id=old_tunnel.tunnel_id,
                seq=-1,
                success=False,
                duration_ms=int(
                    (time.monotonic() - started) * 1000
                ),
                hops=old_tunnel.route.hop_count,
                error=f"rebuild failed: {new_res.error}",
            )
        with self._lock:
            new_tunnel = self._tunnels.get(
                new_res.tunnel_id
            )
            if new_tunnel is not None:
                new_tunnel.rebuild_count = (
                    old_tunnel.rebuild_count + 1
                )
        send_res = self.send_via_tunnel(
            new_res.tunnel_id,
            payload,
            e2e_session_id=e2e_session_id,
            rebuild_on_fail=False,
        )
        log.info(
            "rebuild_and_send: old=%s new=%s success=%s",
            old_tunnel.tunnel_id.hex()[:8],
            new_res.tunnel_id.hex()[:8],
            send_res.success,
        )
        return SendResult(
            tunnel_id=new_res.tunnel_id,
            seq=send_res.seq,
            success=send_res.success,
            duration_ms=int(
                (time.monotonic() - started) * 1000
            ),
            hops=new_res.hops,
            error=send_res.error,
        )

    # ------------------------------------------------------------------
    # обратное направление (E2E TLS)
    # ------------------------------------------------------------------

    def send_back(
        self,
        tunnel_id: bytes,
        payload: bytes,
        e2e_session_id: bytes | None = None,
    ) -> SendResult:
        started = time.monotonic()
        with self._lock:
            inc = self._incoming.get(tunnel_id)
        if inc is None:
            return SendResult(
                tunnel_id=tunnel_id,
                seq=-1,
                success=False,
                duration_ms=0,
                hops=0,
                error="unknown tunnel_id",
            )
        route = inc["route"]
        my_index = inc["my_index"]
        originator = inc.get("originator")
        if originator is None:
            return SendResult(
                tunnel_id=tunnel_id,
                seq=-1,
                success=False,
                duration_ms=0,
                hops=0,
                error="originator unknown",
            )
        if my_index == 0:
            next_contact = originator
        else:
            next_contact = route[my_index - 1]
        seq = secrets.randbits(31)
        sid = (
            e2e_session_id
            if e2e_session_id is not None
            else secrets.token_bytes(16)
        )
        msg = TunnelData(
            sender=self._node.local_contact(),
            tunnel_id=tunnel_id,
            hop_index=my_index,
            payload=payload,
            seq=seq,
            e2e_session_id=sid,
            reverse=True,
        )
        try:
            resp = self._node.send_request(
                next_contact,
                msg,
                timeout_ms=(
                    self._node.config.read_timeout_ms
                ),
            )
        except Exception as exc:
            log.warning(
                "send_back: send to %s failed: %s",
                next_contact.node_id.hex()[:8],
                exc,
            )
            return SendResult(
                tunnel_id=tunnel_id,
                seq=seq,
                success=False,
                duration_ms=int(
                    (time.monotonic() - started) * 1000
                ),
                hops=0,
                error=str(exc),
            )
        if isinstance(resp, TunnelAck) and resp.delivered:
            log.info(
                "send_back: tunnel_id=%s seq=%d "
                "delivered",
                tunnel_id.hex()[:8],
                seq,
            )
            return SendResult(
                tunnel_id=tunnel_id,
                seq=seq,
                success=True,
                duration_ms=int(
                    (time.monotonic() - started) * 1000
                ),
                hops=my_index + 1,
            )
        return SendResult(
            tunnel_id=tunnel_id,
            seq=seq,
            success=False,
            duration_ms=int(
                (time.monotonic() - started) * 1000
            ),
            hops=0,
            error="no ack",
        )

    def close_tunnel(
        self, tunnel_id: bytes, reason: str = ""
    ) -> bool:
        with self._lock:
            tunnel = self._tunnels.get(tunnel_id)
            if tunnel is None:
                return False
            tunnel.state = TunnelState.CLOSING
        try:
            full_chain = tunnel.route.full_chain
            msg = TunnelClose(
                sender=self._node.local_contact(),
                tunnel_id=tunnel_id,
                reason=reason,
            )
            self._node.send_request(
                full_chain[0],
                msg,
                timeout_ms=(
                    self._node.config.read_timeout_ms
                ),
            )
        except Exception as exc:
            log.warning(
                "close_tunnel: send failed: %s", exc
            )
        with self._lock:
            tunnel.state = TunnelState.DEAD
        return True

    def get_tunnel(
        self, tunnel_id: bytes
    ) -> Tunnel | None:
        with self._lock:
            return self._tunnels.get(tunnel_id)

    def list_tunnels(self) -> list[Tunnel]:
        with self._lock:
            return list(self._tunnels.values())

    # ------------------------------------------------------------------
    # входящие
    # ------------------------------------------------------------------

    def on_build(self, msg: TunnelBuild) -> object:
        from ..protocol.messages import (
            TunnelBuildFail,
            TunnelBuildOk,
        )

        route = msg.route
        if not route:
            return TunnelBuildFail(
                responder=self._node.local_contact(),
                tunnel_id=msg.tunnel_id,
                hop_index=0,
                reason="empty route",
            )
        if len(route) > msg.max_hops:
            return TunnelBuildFail(
                responder=self._node.local_contact(),
                tunnel_id=msg.tunnel_id,
                hop_index=0,
                reason="hop limit exceeded",
            )
        my_id = self._node.identity.node_id
        try:
            my_index = next(
                i
                for i, c in enumerate(route)
                if c.node_id == my_id
            )
        except StopIteration:
            return TunnelBuildFail(
                responder=self._node.local_contact(),
                tunnel_id=msg.tunnel_id,
                hop_index=0,
                reason="not in route",
            )

        ids = [c.node_id for c in route]
        if len(ids) != len(set(ids)):
            return TunnelBuildFail(
                responder=self._node.local_contact(),
                tunnel_id=msg.tunnel_id,
                hop_index=my_index,
                reason="loop in route",
            )

        originator = (
            msg.originator
            if msg.originator is not None
            else msg.sender
        )

        now = int(time.time() * 1000)
        with self._lock:
            self._incoming[msg.tunnel_id] = {
                "route": route,
                "my_index": my_index,
                "expires_at_ms": now + msg.ttl_ms,
                "sender": msg.sender,
                "originator": originator,
            }

        if my_index == len(route) - 1:
            log.info(
                "on_build: we are receiver tunnel=%s",
                msg.tunnel_id.hex()[:8],
            )
            return TunnelBuildOk(
                responder=self._node.local_contact(),
                tunnel_id=msg.tunnel_id,
                hop_index=my_index,
                accepted=True,
            )

        next_contact = route[my_index + 1]
        fwd = TunnelBuild(
            sender=self._node.local_contact(),
            tunnel_id=msg.tunnel_id,
            route=route,
            max_hops=msg.max_hops,
            ttl_ms=msg.ttl_ms,
            originator=originator,
        )
        try:
            resp = self._node.send_request(
                next_contact,
                fwd,
                timeout_ms=(
                    self._node.config.read_timeout_ms
                ),
            )
        except Exception as exc:
            log.warning(
                "on_build: forward to %s failed: %s",
                next_contact.node_id.hex()[:8],
                exc,
            )
            return TunnelBuildFail(
                responder=self._node.local_contact(),
                tunnel_id=msg.tunnel_id,
                hop_index=my_index,
                reason=f"forward failed: {exc}",
            )
        if isinstance(resp, TunnelBuildFail):
            return TunnelBuildFail(
                responder=self._node.local_contact(),
                tunnel_id=msg.tunnel_id,
                hop_index=my_index,
                reason=f"downstream fail: {resp.reason}",
            )
        if not isinstance(resp, TunnelBuildOk):
            return TunnelBuildFail(
                responder=self._node.local_contact(),
                tunnel_id=msg.tunnel_id,
                hop_index=my_index,
                reason=(
                    f"unexpected downstream: "
                    f"{type(resp).__name__}"
                ),
            )
        log.info(
            "on_build: relay hop_index=%d tunnel=%s OK",
            my_index,
            msg.tunnel_id.hex()[:8],
        )
        return TunnelBuildOk(
            responder=self._node.local_contact(),
            tunnel_id=msg.tunnel_id,
            hop_index=my_index,
            accepted=True,
        )

    def on_data(self, msg: TunnelData) -> object:
        from ..protocol.messages import TunnelAck

        with self._lock:
            inc = self._incoming.get(msg.tunnel_id)
            tunnel = self._tunnels.get(msg.tunnel_id)

        if inc is None and tunnel is not None:
            if msg.reverse:
                log.info(
                    "on_data: initiator got reverse "
                    "tunnel=%s seq=%d",
                    msg.tunnel_id.hex()[:8],
                    msg.seq,
                )
                self._put_tunnel_data(
                    msg.tunnel_id, msg.payload
                )
                return TunnelAck(
                    responder=self._node.local_contact(),
                    tunnel_id=msg.tunnel_id,
                    seq=msg.seq,
                    delivered=True,
                )
            return TunnelAck(
                responder=self._node.local_contact(),
                tunnel_id=msg.tunnel_id,
                seq=msg.seq,
                delivered=False,
            )

        if inc is None:
            log.warning(
                "on_data: unknown tunnel=%s",
                msg.tunnel_id.hex()[:8],
            )
            return TunnelAck(
                responder=self._node.local_contact(),
                tunnel_id=msg.tunnel_id,
                seq=msg.seq,
                delivered=False,
            )
        if inc["expires_at_ms"] < int(
            time.time() * 1000
        ):
            with self._lock:
                self._incoming.pop(msg.tunnel_id, None)
            return TunnelAck(
                responder=self._node.local_contact(),
                tunnel_id=msg.tunnel_id,
                seq=msg.seq,
                delivered=False,
            )
        route = inc["route"]
        my_index = inc["my_index"]
        originator = inc.get("originator")

        if msg.reverse:
            if my_index == 0:
                next_contact = originator
            else:
                next_contact = route[my_index - 1]
            if next_contact is None:
                return TunnelAck(
                    responder=self._node.local_contact(),
                    tunnel_id=msg.tunnel_id,
                    seq=msg.seq,
                    delivered=False,
                )
            fwd = TunnelData(
                sender=self._node.local_contact(),
                tunnel_id=msg.tunnel_id,
                hop_index=my_index - 1
                if my_index > 0
                else 0,
                payload=msg.payload,
                seq=msg.seq,
                e2e_session_id=msg.e2e_session_id,
                reverse=True,
            )
            try:
                resp = self._node.send_request(
                    next_contact,
                    fwd,
                    timeout_ms=(
                        self._node.config.read_timeout_ms
                    ),
                )
            except Exception as exc:
                log.warning(
                    "on_data: reverse forward to %s "
                    "failed: %s",
                    next_contact.node_id.hex()[:8],
                    exc,
                )
                return TunnelAck(
                    responder=self._node.local_contact(),
                    tunnel_id=msg.tunnel_id,
                    seq=msg.seq,
                    delivered=False,
                )
            if isinstance(resp, TunnelAck) and resp.delivered:
                return TunnelAck(
                    responder=self._node.local_contact(),
                    tunnel_id=msg.tunnel_id,
                    seq=msg.seq,
                    delivered=True,
                )
            return TunnelAck(
                responder=self._node.local_contact(),
                tunnel_id=msg.tunnel_id,
                seq=msg.seq,
                delivered=False,
            )

        # Прямое направление (reverse=False)
        if my_index == len(route) - 1:
            log.info(
                "on_data: receiver got tunnel=%s seq=%d "
                "payload_len=%d",
                msg.tunnel_id.hex()[:8],
                msg.seq,
                len(msg.payload),
            )
            if msg.e2e_session_id != b"\x00" * 16:
                try:
                    self._node.app_service.on_e2e_data(
                        msg.tunnel_id, msg.payload
                    )
                except Exception:  # noqa: BLE001
                    log.exception("on_e2e_data failed")
                    return TunnelAck(
                        responder=self._node.local_contact(),
                        tunnel_id=msg.tunnel_id,
                        seq=msg.seq,
                        delivered=False,
                    )
            else:
                try:
                    self._node.app_deliver(
                        tunnel_id=msg.tunnel_id,
                        payload=msg.payload,
                        e2e_session_id=msg.e2e_session_id,
                        sender=msg.sender,
                        seq=msg.seq,
                    )
                except Exception:  # noqa: BLE001
                    log.exception("app_deliver failed")
                    return TunnelAck(
                        responder=self._node.local_contact(),
                        tunnel_id=msg.tunnel_id,
                        seq=msg.seq,
                        delivered=False,
                    )
            return TunnelAck(
                responder=self._node.local_contact(),
                tunnel_id=msg.tunnel_id,
                seq=msg.seq,
                delivered=True,
            )
        next_contact = route[my_index + 1]
        fwd = TunnelData(
            sender=self._node.local_contact(),
            tunnel_id=msg.tunnel_id,
            hop_index=my_index + 1,
            payload=msg.payload,
            seq=msg.seq,
            e2e_session_id=msg.e2e_session_id,
            reverse=False,
        )
        try:
            resp = self._node.send_request(
                next_contact,
                fwd,
                timeout_ms=(
                    self._node.config.read_timeout_ms
                ),
            )
        except Exception as exc:
            log.warning(
                "on_data: forward to %s failed: %s",
                next_contact.node_id.hex()[:8],
                exc,
            )
            return TunnelAck(
                responder=self._node.local_contact(),
                tunnel_id=msg.tunnel_id,
                seq=msg.seq,
                delivered=False,
            )
        if isinstance(resp, TunnelAck) and resp.delivered:
            return TunnelAck(
                responder=self._node.local_contact(),
                tunnel_id=msg.tunnel_id,
                seq=msg.seq,
                delivered=True,
            )
        return TunnelAck(
            responder=self._node.local_contact(),
            tunnel_id=msg.tunnel_id,
            seq=msg.seq,
            delivered=False,
        )

    def on_ack(self, msg: TunnelAck) -> None:
        with self._lock:
            tunnel = self._tunnels.get(msg.tunnel_id)
            if tunnel is not None:
                tunnel.acks[msg.seq] = msg.delivered
                if not msg.delivered:
                    tunnel.state = TunnelState.DEGRADED

    def on_close(self, msg: TunnelClose) -> None:
        with self._lock:
            self._incoming.pop(msg.tunnel_id, None)
            tunnel = self._tunnels.get(msg.tunnel_id)
            if tunnel is not None:
                tunnel.state = TunnelState.DEAD
                tunnel.last_error = (
                    f"closed: {msg.reason}"
                )