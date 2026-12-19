from __future__ import annotations

import json
import logging
import threading
import time
from pathlib import Path

from .record import NodeRecord
from .record_validator import (
    RecordValidationError,
    choose_newer,
    validate_record,
)

log = logging.getLogger(__name__)


class DHTStore:
    def __init__(
        self,
        state_dir: Path,
        verify_signature,
    ) -> None:
        self._state_dir = state_dir
        # FIX: создать каталог состояния, если его нет
        # (иначе _persist падает с FileNotFoundError в тестах,
        #  где DHTStore(tmp_path / "s", ...) вызывается напрямую)
        self._state_dir.mkdir(parents=True, exist_ok=True)
        self._verify_signature = verify_signature
        self._lock = threading.RLock()
        self._records: dict[bytes, NodeRecord] = {}
        self._path = state_dir / "dht_store.json"
        self._load()

    # --- persistence ---

    def _load(self) -> None:
        if not self._path.exists():
            return
        try:
            raw = json.loads(
                self._path.read_text(encoding="utf-8")
            )
        except (OSError, json.JSONDecodeError) as exc:
            log.warning("cannot load dht store: %s", exc)
            return
        for key_hex, rec_dict in raw.get("records", {}).items():
            try:
                key = bytes.fromhex(key_hex)
                rec = NodeRecord.from_dict(rec_dict)
                if rec.is_expired():
                    continue
                validate_record(rec, self._verify_signature)
                self._records[key] = rec
            except (ValueError, RecordValidationError) as exc:
                log.warning(
                    "skip bad stored record %s: %s", key_hex, exc
                )

    def _persist(self) -> None:
        # FIX: на всякий случай гарантируем существование
        # родительского каталога (идемпотентно)
        self._path.parent.mkdir(parents=True, exist_ok=True)
        data = {
            "records": {
                k.hex(): v.to_dict()
                for k, v in self._records.items()
            }
        }
        tmp = self._path.with_suffix(".tmp")
        tmp.write_text(
            json.dumps(data, ensure_ascii=False),
            encoding="utf-8",
        )
        tmp.replace(self._path)

    # --- API ---

    def put(self, key: bytes, record: NodeRecord) -> bool:
        try:
            validate_record(record, self._verify_signature)
        except RecordValidationError as exc:
            log.info(
                "store.put rejected key=%s: %s",
                key.hex()[:8],
                exc,
            )
            return False

        with self._lock:
            existing = self._records.get(key)
            chosen = choose_newer(existing, record)
            if chosen is None:
                return False
            self._records[key] = chosen
            self._persist()
            return True

    def get(self, key: bytes) -> NodeRecord | None:
        with self._lock:
            rec = self._records.get(key)
            if rec is None:
                return None
            if rec.is_expired():
                del self._records[key]
                self._persist()
                return None
            return rec

    # FIX B15: явный метод delete вместо доступа к _records
    def delete(self, key: bytes) -> bool:
        with self._lock:
            if key in self._records:
                del self._records[key]
                self._persist()
                return True
            return False

    def expire_sweep(
        self, now_ms: int | None = None
    ) -> int:
        now = (
            now_ms
            if now_ms is not None
            else int(time.time() * 1000)
        )
        with self._lock:
            expired = [
                k
                for k, v in self._records.items()
                if v.is_expired(now)
            ]
            for k in expired:
                del self._records[k]
            if expired:
                self._persist()
            return len(expired)

    def keys(self) -> list[bytes]:
        with self._lock:
            return list(self._records.keys())

    def __len__(self) -> int:
        with self._lock:
            return len(self._records)