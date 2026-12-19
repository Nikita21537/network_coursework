from __future__ import annotations

import logging
import socket
from dataclasses import dataclass, field
from typing import Iterator

from .framing import Frame, FrameDecoder, NeedMoreData, ProtocolError

log = logging.getLogger(__name__)

_CHUNK_SIZE = 4096


@dataclass
class Connection:
    sock: socket.socket
    peer: tuple[str, int]
    decoder: FrameDecoder
    connection_id: int
    _closed: bool = field(default=False, init=False)
    _session_id: bytes = field(default=b"", init=False)
    _seen_message_ids: set[bytes] = field(default_factory=set, init=False)
    replay_rejected: int = field(default=0, init=False)

    def _is_replay(self, frame: Frame) -> bool:
        from ..protocol.codec import decode_payload

        try:
            msg = decode_payload(frame.type, frame.payload)
        except Exception:
            return False

        sid = getattr(msg, "session_id", None)
        mid = getattr(msg, "message_id", None)
        if sid is None or mid is None:
            return False

        if not self._session_id:
            self._session_id = sid

        if sid != self._session_id:
            log.warning(
                "replay rejected: session mismatch (%s != %s)",
                sid.hex()[:8],
                self._session_id.hex()[:8],
            )
            self.replay_rejected += 1
            return True

        if mid in self._seen_message_ids:
            log.warning(
                "replay rejected: duplicate message_id=%s", mid.hex()[:8]
            )
            self.replay_rejected += 1
            return True

        self._seen_message_ids.add(mid)
        return False

    def recv_frames(self, max_frames: int | None = None) -> Iterator[Frame]:
        count = 0
        try:
            while True:
                while True:
                    try:
                        frame = self.decoder.next_frame()
                    except NeedMoreData:
                        break
                    except ProtocolError:
                        raise

                    if self._is_replay(frame):
                        continue

                    yield frame
                    count += 1
                    if max_frames is not None and count >= max_frames:
                        return

                try:
                    chunk = self.sock.recv(_CHUNK_SIZE)
                except socket.timeout as exc:
                    raise ProtocolError("TIMEOUT", "read timeout") from exc
                except OSError as exc:
                    raise ProtocolError("CLOSED", f"socket error: {exc}") from exc

                if not chunk:
                    if self.decoder.has_buffered_data():
                        raise ProtocolError(
                            "TRUNCATED_FRAME",
                            "connection closed with incomplete frame in decoder buffer",
                        )
                    log.info(
                        "connection id=%d closed by peer (clean EOF)",
                        self.connection_id,
                    )
                    return

                self.decoder.feed(chunk)
        finally:
            self.close()

    def send_frame(self, frame: Frame) -> None:
        if self._closed:
            raise ProtocolError("CLOSED", "connection is closed")
        try:
            self.sock.sendall(frame.encode())
        except OSError as exc:
            raise ProtocolError("CLOSED", f"send failed: {exc}") from exc

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass

    @property
    def closed(self) -> bool:
        return self._closed