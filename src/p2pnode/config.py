from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Config:
    node_state_dir: Path
    listen_host: str
    listen_port: int
    bootstrap_peers: tuple[str, ...]
    node_id_bits: int
    k_bucket_size: int
    alpha: int
    connect_timeout_ms: int
    read_timeout_ms: int
    ping_timeout_ms: int
    max_frame_payload: int
    protocol_version: int
    log_level: str

    # --- этап 3: DHT-записи ---
    record_ttl_ms: int = 180_000
    republish_interval_s: float = 60.0
    store_refresh_s: float = 30.0
    replication_factor: int = 3

    def __post_init__(self) -> None:
        if self.node_id_bits != 256:
            raise ValueError("node_id_bits must be 256")
        if self.k_bucket_size <= 0:
            raise ValueError("k_bucket_size must be > 0")
        if self.alpha <= 0:
            raise ValueError("alpha must be > 0")
        if self.max_frame_payload <= 0:
            raise ValueError("max_frame_payload must be > 0")
        if not (120_000 <= self.record_ttl_ms <= 300_000):
            raise ValueError(
                "record_ttl_ms must be in [120000, 300000] per ТЗ §10.3"
            )
        if self.republish_interval_s > self.record_ttl_ms / 2000.0:
            raise ValueError("republish_interval_s must be <= TTL/2")
        if self.replication_factor < 1:
            raise ValueError("replication_factor must be >= 1")

    # ------------------------------------------------------------------
    # Загрузка
    # ------------------------------------------------------------------

    @staticmethod
    def load(config_path: Path | str) -> "Config":
        """Загрузить конфиг из файла KEY=VALUE (как в *.env).

        Значения из файла имеют приоритет над os.environ: они явно
        заданы для конкретного узла.
        """
        path = Path(config_path)
        file_vars: dict[str, str] = {}
        if path.exists():
            for raw in path.read_text(encoding="utf-8").splitlines():
                line = raw.strip()
                if not line or line.startswith("#"):
                    continue
                if "=" not in line:
                    continue
                k, _, v = line.partition("=")
                file_vars[k.strip()] = v.strip()
        return Config._from_mapping(file_vars)

    @staticmethod
    def from_env() -> "Config":
        return Config._from_mapping({})

    @staticmethod
    def _from_mapping(file_vars: dict[str, str]) -> "Config":
        def get(name: str, default: str | None = None) -> str | None:
            if name in file_vars:
                return file_vars[name]
            return os.environ.get(name, default)

        def req(name: str) -> str:
            v = get(name)
            if v is None or v == "":
                raise RuntimeError(f"required config var {name} is not set")
            return v

        bootstrap_raw = (get("BOOTSTRAP_PEERS", "") or "").strip()
        bootstrap = tuple(
            p.strip() for p in bootstrap_raw.split(",") if p.strip()
        )

        return Config(
            node_state_dir=Path(req("NODE_STATE_DIR")),
            listen_host=get("LISTEN_HOST", "127.0.0.1"),
            listen_port=int(req("LISTEN_PORT")),
            bootstrap_peers=bootstrap,
            node_id_bits=int(get("NODE_ID_BITS", "256")),
            k_bucket_size=int(get("K_BUCKET_SIZE", "3")),
            alpha=int(get("ALPHA", "3")),
            connect_timeout_ms=int(get("CONNECT_TIMEOUT_MS", "3000")),
            read_timeout_ms=int(get("READ_TIMEOUT_MS", "5000")),
            ping_timeout_ms=int(get("PING_TIMEOUT_MS", "5000")),
            max_frame_payload=int(get("MAX_FRAME_PAYLOAD", "65536")),
            protocol_version=int(get("PROTOCOL_VERSION", "1")),
            log_level=get("LOG_LEVEL", "INFO"),
            record_ttl_ms=int(get("RECORD_TTL_MS", "180000")),
            republish_interval_s=float(get("REPUBLISH_INTERVAL_S", "60")),
            store_refresh_s=float(get("STORE_REFRESH_S", "30")),
            replication_factor=int(get("REPLICATION_FACTOR", "3")),
        )