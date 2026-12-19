from __future__ import annotations

from dataclasses import dataclass, field

from ..identity.node_id import compute_node_id


@dataclass(frozen=True)
class Contact:
    node_id: bytes
    identity_algorithm: str
    identity_public_key: bytes
    host: str
    port: int

    def __post_init__(self) -> None:
        if len(self.node_id) != 32:
            raise ValueError("node_id must be 32 bytes")
        if self.identity_algorithm != "ed25519":
            raise ValueError(
                f"unsupported identity_algorithm: "
                f"{self.identity_algorithm!r}"
            )
        if len(self.identity_public_key) != 32:
            raise ValueError(
                "identity_public_key must be 32 raw bytes"
            )
        if not (0 < self.port < 65536):
            raise ValueError("port out of range")
        if not self.host:
            raise ValueError("host must be non-empty")
        derived = compute_node_id(self.identity_public_key)
        if derived != self.node_id:
            raise ValueError(
                "node_id does not match "
                "SHA-256(canonical_encode(identity_public_key))"
            )


@dataclass(frozen=True)
class Ping:
    sender: Contact
    timestamp_ms: int
    session_id: bytes = b"\x00" * 16
    message_id: bytes = b"\x00" * 16

    def __post_init__(self) -> None:
        if len(self.session_id) != 16:
            raise ValueError("session_id must be 16 bytes")
        if len(self.message_id) != 16:
            raise ValueError("message_id must be 16 bytes")


@dataclass(frozen=True)
class Pong:
    responder: Contact
    ping_timestamp_ms: int
    responder_timestamp_ms: int


@dataclass(frozen=True)
class FindNodeRequest:
    sender: Contact
    target_node_id: bytes

    def __post_init__(self) -> None:
        if len(self.target_node_id) != 32:
            raise ValueError("target_node_id must be 32 bytes")


@dataclass(frozen=True)
class FindNodeResponse:
    responder: Contact
    target_node_id: bytes
    contacts: tuple[Contact, ...] = field(default_factory=tuple)

    def __post_init__(self) -> None:
        if len(self.target_node_id) != 32:
            raise ValueError("target_node_id must be 32 bytes")


@dataclass(frozen=True)
class StoreRequest:
    sender: Contact
    key: bytes
    record: dict

    def __post_init__(self) -> None:
        if len(self.key) != 32:
            raise ValueError("key must be 32 bytes")


@dataclass(frozen=True)
class StoreResponse:
    responder: Contact
    key: bytes
    stored: bool
    reason: str = ""

    def __post_init__(self) -> None:
        if len(self.key) != 32:
            raise ValueError("key must be 32 bytes")


@dataclass(frozen=True)
class FindValueRequest:
    sender: Contact
    key: bytes

    def __post_init__(self) -> None:
        if len(self.key) != 32:
            raise ValueError("key must be 32 bytes")


@dataclass(frozen=True)
class FindValueResponse:
    responder: Contact
    key: bytes
    record: dict | None
    contacts: tuple[Contact, ...] = field(default_factory=tuple)

    def __post_init__(self) -> None:
        if len(self.key) != 32:
            raise ValueError("key must be 32 bytes")


# ------------------------------------------------------------------
# Этап 5: туннели
# ------------------------------------------------------------------

@dataclass(frozen=True)
class TunnelBuild:
    sender: Contact
    tunnel_id: bytes
    route: tuple[Contact, ...]
    max_hops: int
    ttl_ms: int
    # FIX: originator — исходный отправитель (для
    # обратного маршрута E2E TLS, ТЗ §11.2)
    originator: Contact | None = None

    def __post_init__(self) -> None:
        if len(self.tunnel_id) != 16:
            raise ValueError("tunnel_id must be 16 bytes")
        if not self.route:
            raise ValueError("route must be non-empty")
        if self.max_hops < 1:
            raise ValueError("max_hops must be >= 1")
        if self.ttl_ms < 1:
            raise ValueError("ttl_ms must be >= 1")


@dataclass(frozen=True)
class TunnelBuildOk:
    responder: Contact
    tunnel_id: bytes
    hop_index: int
    accepted: bool = True

    def __post_init__(self) -> None:
        if len(self.tunnel_id) != 16:
            raise ValueError("tunnel_id must be 16 bytes")
        if self.hop_index < 0:
            raise ValueError("hop_index must be >= 0")


@dataclass(frozen=True)
class TunnelBuildFail:
    responder: Contact
    tunnel_id: bytes
    hop_index: int
    reason: str

    def __post_init__(self) -> None:
        if len(self.tunnel_id) != 16:
            raise ValueError("tunnel_id must be 16 bytes")


@dataclass(frozen=True)
class TunnelData:
    sender: Contact
    tunnel_id: bytes
    hop_index: int
    payload: bytes
    seq: int
    e2e_session_id: bytes
    # FIX: reverse=True — обратное направление
    # (получатель → инициатор), для E2E TLS
    reverse: bool = False

    def __post_init__(self) -> None:
        if len(self.tunnel_id) != 16:
            raise ValueError("tunnel_id must be 16 bytes")
        if len(self.e2e_session_id) != 16:
            raise ValueError(
                "e2e_session_id must be 16 bytes"
            )
        if self.seq < 0:
            raise ValueError("seq must be >= 0")


@dataclass(frozen=True)
class TunnelAck:
    responder: Contact
    tunnel_id: bytes
    seq: int
    delivered: bool = True


@dataclass(frozen=True)
class TunnelClose:
    sender: Contact
    tunnel_id: bytes
    reason: str = ""


# ------------------------------------------------------------------
# Этап 6: прикладной слой
# ------------------------------------------------------------------

@dataclass(frozen=True)
class AppMessage:
    sender: Contact
    receiver: Contact
    message_id: bytes
    timestamp_ms: int
    payload: bytes

    def __post_init__(self) -> None:
        if len(self.message_id) != 16:
            raise ValueError(
                "message_id must be 16 bytes"
            )


@dataclass(frozen=True)
class AppAck:
    responder: Contact
    message_id: bytes
    delivered: bool = True

    def __post_init__(self) -> None:
        if len(self.message_id) != 16:
            raise ValueError(
                "message_id must be 16 bytes"
            )


@dataclass(frozen=True)
class ErrorMessage:
    code: str
    message: str