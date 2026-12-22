from __future__ import annotations

import socket
import struct
import subprocess
import tempfile
import threading
import time
from pathlib import Path
import shutil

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


def make_config(port: int, state_dir: Path) -> Config:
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
        log_level="WARNING",
        tls_enabled=True,
    )


def contact_for(node: Node, port: int | None = None) -> Contact:
    return Contact(
        node_id=node.identity.node_id,
        identity_algorithm=node.identity.algorithm,
        identity_public_key=node.identity.public_key,
        host="127.0.0.1",
        port=port or node.config.listen_port,
    )


def _eth_ip_tcp(payload: bytes, sport: int, dport: int) -> bytes:
    eth = b"\x00" * 12 + struct.pack("!H", 0x0800)
    total_len = 20 + 20 + len(payload)
    ip = struct.pack(
        "!BBHHHBBH4s4s",
        0x45, 0, total_len, 0, 0, 64, 6, 0,
        socket.inet_aton("127.0.0.1"),
        socket.inet_aton("127.0.0.1"),
    )
    tcp = struct.pack(
        "!HHLLBBHHH",
        sport, dport, 0, 0, 0x50, 0x18, 65535, 0, 0,
    )
    return eth + ip + tcp + payload


class PcapProxy:
    """TCP-прокси, пишущий перехваченные байты в .pcap."""

    def __init__(self, listen_port: int, target_port: int, pcap_path: Path):
        self.listen_port = listen_port
        self.target_port = target_port
        self.pcap_path = pcap_path
        self._captured: list[tuple[int, bytes]] = []
        self._lock = threading.Lock()
        self._sock: socket.socket | None = None
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()

    def start(self) -> None:
        s = socket.socket()
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind(("127.0.0.1", self.listen_port))
        s.listen(16)
        s.settimeout(0.2)
        self._sock = s
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._sock:
            try:
                self._sock.close()
            except OSError:
                pass
        if self._thread:
            self._thread.join(timeout=2.0)
        self._write_pcap()

    @property
    def captured(self) -> bytes:
        with self._lock:
            return b"".join(p for _, p in self._captured)

    def _record(self, direction: int, data: bytes) -> None:
        with self._lock:
            self._captured.append((direction, data))

    def _pipe(self, src: socket.socket, dst: socket.socket, direction: int) -> None:
        try:
            while not self._stop.is_set():
                try:
                    chunk = src.recv(4096)
                except socket.timeout:
                    continue
                except OSError:
                    break
                if not chunk:
                    break
                self._record(direction, chunk)
                try:
                    dst.sendall(chunk)
                except OSError:
                    break
        finally:
            try:
                dst.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def _loop(self) -> None:
        assert self._sock is not None
        while not self._stop.is_set():
            try:
                client, _ = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            try:
                upstream = socket.create_connection(
                    ("127.0.0.1", self.target_port), timeout=2.0
                )
            except OSError:
                client.close()
                continue
            client.settimeout(0.5)
            upstream.settimeout(0.5)
            threading.Thread(
                target=self._pipe,
                args=(client, upstream, 0),
                daemon=True,
            ).start()
            threading.Thread(
                target=self._pipe,
                args=(upstream, client, 1),
                daemon=True,
            ).start()

    def _write_pcap(self) -> None:
        self.pcap_path.parent.mkdir(parents=True, exist_ok=True)
        ghdr = struct.pack(
            "<IHHIIII",
            0xA1B2C3D4,
            2, 4,
            0, 0,
            65535,
            1,
        )
        with self.pcap_path.open("wb") as fh:
            fh.write(ghdr)
            with self._lock:
                items = list(self._captured)
            for direction, payload in items:
                pkt = _eth_ip_tcp(
                    payload,
                    sport=self.listen_port if direction == 0 else self.target_port,
                    dport=self.target_port if direction == 0 else self.listen_port,
                )
                phdr = struct.pack(
                    "<IIII", 0, 0, len(pkt), len(pkt)
                )
                fh.write(phdr)
                fh.write(pkt)


def _find_wireshark() -> str | None:
    exe = shutil.which("wireshark")
    if exe:
        return exe
    candidates = [
        r"C:\Program Files\Wireshark\Wireshark.exe",
        r"C:\Program Files (x86)\Wireshark\Wireshark.exe",
    ]
    for c in candidates:
        if Path(c).exists():
            return c
    return None


def open_in_wireshark(pcap_path: Path) -> None:
    ws = _find_wireshark()
    if ws is None:
        print(f"Wireshark не найден. Откройте вручную:\n  {pcap_path}")
        return
    try:
        subprocess.Popen([ws, str(pcap_path)])
        print(f"Wireshark запущен: {pcap_path}")
    except Exception as exc:
        print(f"Не удалось запустить Wireshark: {exc}")
        print(f"Откройте вручную: {pcap_path}")


def main() -> None:
    out_dir = Path("experiments") / "out" / "pcap"
    out_dir.mkdir(parents=True, exist_ok=True)

    text = input("Введите сообщение (Enter — по умолчанию SPRINT5_E2E_SECRET_MARKER_2026): ").strip()
    if not text:
        text = "SPRINT5_E2E_SECRET_MARKER_2026"
    marker = text.encode("utf-8")

    with (
        tempfile.TemporaryDirectory() as dI,
        tempfile.TemporaryDirectory() as dR1,
        tempfile.TemporaryDirectory() as dR2,
        tempfile.TemporaryDirectory() as dC,
    ):
        pI, pR1, pR2, pC = free_port(), free_port(), free_port(), free_port()
        I = Node(make_config(pI, Path(dI)))
        R1 = Node(make_config(pR1, Path(dR1)))
        R2 = Node(make_config(pR2, Path(dR2)))
        C = Node(make_config(pC, Path(dC)))
        for n in (I, R1, R2, C):
            n.start()
        time.sleep(0.3)

        proxy_r1_port = free_port()
        proxy_r2_port = free_port()
        proxy_c_port = free_port()
        proxy_r1 = PcapProxy(proxy_r1_port, pR1, out_dir / "tunnel_r1.pcap")
        proxy_r2 = PcapProxy(proxy_r2_port, pR2, out_dir / "tunnel_r2.pcap")
        proxy_c = PcapProxy(proxy_c_port, pC, out_dir / "tunnel_c.pcap")
        for pr in (proxy_r1, proxy_r2, proxy_c):
            pr.start()

        try:
            time.sleep(0.3)
            I.ping(contact_for(R1, proxy_r1_port))
            I.ping(contact_for(R2, proxy_r2_port))
            R1.ping(contact_for(R2, proxy_r2_port))
            R2.ping(contact_for(C, proxy_c_port))

            print()
            print("Маршрут туннеля:")
            print(
                f"  I  ({I.identity.node_id.hex()[:8]})  ->  "
                f"R1 ({R1.identity.node_id.hex()[:8]})  ->  "
                f"R2 ({R2.identity.node_id.hex()[:8]})  ->  "
                f"C  ({C.identity.node_id.hex()[:8]})"
            )
            print()

            sent = I.send_message(
                contact_for(C, proxy_c_port),
                marker,
            )
            print(
                f"[I] delivered={sent.delivered} tunnel={sent.tunnel_id.hex()[:8]} "
                f"len={len(marker)} байт"
            )
            time.sleep(0.3)

            hist = C.get_received_history()
            if hist:
                last = hist[-1]
                try:
                    got = last.payload.decode("utf-8", errors="replace")
                except Exception:
                    got = repr(last.payload)
                print(
                    f"[C] получено: len={last.payload_len} байт "
                    f"text={got!r}"
                )

            for name, pr in (("r1", proxy_r1), ("r2", proxy_r2), ("c", proxy_c)):
                data = pr.captured
                found = marker in data
                print(f"[{name}] bytes={len(data)} marker_found={found}")
                assert not found, f"plaintext marker found in {name}!"
            print("OK: маркер не найден ни в одном потоке")
        finally:
            for pr in (proxy_r1, proxy_r2, proxy_c):
                pr.stop()
            for n in (I, R1, R2, C):
                try:
                    n.stop()
                except Exception:
                    pass
            for name in ("tunnel_r1.pcap", "tunnel_r2.pcap", "tunnel_c.pcap"):
                print(f"pcap: {out_dir / name}")

    open_in_wireshark(out_dir / "tunnel_r1.pcap")


if __name__ == "__main__":
    main()