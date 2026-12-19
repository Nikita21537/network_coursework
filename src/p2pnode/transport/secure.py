from __future__ import annotations

import socket
import ssl
from pathlib import Path


def create_server_ssl_context(
    cert_path: Path, key_path: Path, ca_path: Path
) -> ssl.SSLContext:
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_3
    ctx.maximum_version = ssl.TLSVersion.TLSv1_3
    ctx.load_cert_chain(certfile=cert_path, keyfile=key_path)
    ctx.verify_mode = ssl.CERT_REQUIRED
    ctx.load_verify_locations(cafile=ca_path)
    ctx.options |= ssl.OP_NO_TICKET
    return ctx


def create_client_ssl_context(
    cert_path: Path, key_path: Path, ca_path: Path
) -> ssl.SSLContext:
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_3
    ctx.maximum_version = ssl.TLSVersion.TLSv1_3
    ctx.load_cert_chain(certfile=cert_path, keyfile=key_path)
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_REQUIRED
    ctx.load_verify_locations(cafile=ca_path)
    ctx.options |= ssl.OP_NO_TICKET
    return ctx


def wrap_client_socket(raw: socket.socket, ctx: ssl.SSLContext) -> ssl.SSLSocket:
    return ctx.wrap_socket(raw, server_hostname="p2pnode")


def get_peer_node_id(tls_sock: ssl.SSLSocket) -> str | None:
    cert = tls_sock.getpeercert()
    if not cert:
        return None
    for rdn in cert.get("subject", ()):
        for name, value in rdn:
            if name == "commonName":
                return value
    return None