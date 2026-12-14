"""Minimal RFC 6455 WebSocket client, stdlib only.

Handshake (with Sec-WebSocket-Accept validation), masked client frames,
fragmentation reassembly, ping->pong, close handshake, ws:// and wss://
(ssl module, certificate verification on by default).
"""
from __future__ import annotations

import base64
import hashlib
import os
import socket
import ssl
import struct
import threading
from urllib.parse import urlparse

_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

OP_CONT, OP_TEXT, OP_BINARY, OP_CLOSE, OP_PING, OP_PONG = 0x0, 0x1, 0x2, 0x8, 0x9, 0xA


class WebSocketClosed(ConnectionError):
    def __init__(self, code: int | None = None, reason: str = ""):
        super().__init__(f"websocket closed code={code} reason={reason!r}")
        self.code, self.reason = code, reason


def encode_frame(opcode: int, payload: bytes, *, fin: bool = True,
                 mask_key: bytes | None = None) -> bytes:
    """Encode one client frame (always masked, per RFC 6455 §5.3)."""
    mask_key = mask_key or os.urandom(4)
    head = bytearray([(0x80 if fin else 0) | opcode])
    n = len(payload)
    if n < 126:
        head.append(0x80 | n)
    elif n < 65536:
        head.append(0x80 | 126)
        head += struct.pack(">H", n)
    else:
        head.append(0x80 | 127)
        head += struct.pack(">Q", n)
    head += mask_key
    masked = bytes(b ^ mask_key[i % 4] for i, b in enumerate(payload))
    return bytes(head) + masked


def decode_frame_header(buf: bytes) -> tuple[bool, int, int, bytes | None, int] | None:
    """Parse a frame header from ``buf``.

    Returns (fin, opcode, payload_len, mask_key, header_len), or None if
    more bytes are needed. Pure helper, unit-tested directly.
    """
    if len(buf) < 2:
        return None
    fin, opcode = bool(buf[0] & 0x80), buf[0] & 0x0F
    masked, length, pos = bool(buf[1] & 0x80), buf[1] & 0x7F, 2
    if length == 126:
        if len(buf) < pos + 2:
            return None
        length = struct.unpack(">H", buf[pos:pos + 2])[0]
        pos += 2
    elif length == 127:
        if len(buf) < pos + 8:
            return None
        length = struct.unpack(">Q", buf[pos:pos + 8])[0]
        pos += 8
    mask_key = None
    if masked:
        if len(buf) < pos + 4:
            return None
        mask_key = buf[pos:pos + 4]
        pos += 4
    return fin, opcode, length, mask_key, pos


class WebSocket:
    def __init__(self, url: str, *, timeout: float = 10.0,
                 ssl_context: ssl.SSLContext | None = None):
        u = urlparse(url)
        if u.scheme not in ("ws", "wss") or not u.hostname:
            raise ValueError(f"unsupported websocket url: {url!r}")
        port = u.port or (443 if u.scheme == "wss" else 80)
        self._send_lock = threading.Lock()
        self._buf = b""
        self.close_code: int | None = None
        self.close_reason = ""
        sock = socket.create_connection((u.hostname, port), timeout=timeout)
        try:
            if u.scheme == "wss":
                ctx = ssl_context or ssl.create_default_context()
                sock = ctx.wrap_socket(sock, server_hostname=u.hostname)
            key = base64.b64encode(os.urandom(16)).decode()
            path = u.path or "/"
            if u.query:
                path += "?" + u.query
            host = f"[{u.hostname}]" if ":" in u.hostname else u.hostname
            sock.sendall((
                f"GET {path} HTTP/1.1\r\nHost: {host}:{port}\r\n"
                "Upgrade: websocket\r\nConnection: Upgrade\r\n"
                f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n"
            ).encode())
            resp = b""
            while b"\r\n\r\n" not in resp:
                chunk = sock.recv(4096)
                if not chunk:
                    raise ConnectionError("handshake closed by server")
                resp += chunk
                if len(resp) > 65536:
                    raise ConnectionError("handshake response too large")
            head, self._buf = resp.split(b"\r\n\r\n", 1)
            lines = head.decode("iso-8859-1").split("\r\n")
            if " 101" not in lines[0]:
                raise ConnectionError(f"handshake failed: {lines[0]!r}")
            headers = {}
            for line in lines[1:]:
                if ":" in line:
                    k, v = line.split(":", 1)
                    headers[k.strip().lower()] = v.strip()
            expected = base64.b64encode(
                hashlib.sha1((key + _GUID).encode()).digest()).decode()
            if headers.get("sec-websocket-accept") != expected:
                raise ConnectionError("handshake failed: bad Sec-WebSocket-Accept")
        except BaseException:
            sock.close()
            raise
        self.sock = sock

    # -- io ---------------------------------------------------------------
    def _read(self, n: int) -> bytes:
        while len(self._buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise WebSocketClosed(self.close_code, self.close_reason)
            self._buf += chunk
        out, self._buf = self._buf[:n], self._buf[n:]
        return out

    def send_text(self, text: str) -> None:
        self._send(OP_TEXT, text.encode())

    def _send(self, opcode: int, payload: bytes) -> None:
        with self._send_lock:
            self.sock.sendall(encode_frame(opcode, payload))

    def recv_text(self) -> str:
        """Return the next complete text message, answering pings."""
        payload = b""
        started = False
        while True:
            fin, opcode, length, mask_key, _ = self._read_header()
            data = self._read(length) if length else b""
            if mask_key:
                data = bytes(b ^ mask_key[i % 4] for i, b in enumerate(data))
            if opcode == OP_PING:
                self._send(OP_PONG, data)
                continue
            if opcode == OP_PONG:
                continue
            if opcode == OP_CLOSE:
                if len(data) >= 2:
                    self.close_code = struct.unpack(">H", data[:2])[0]
                    self.close_reason = data[2:].decode("utf-8", "replace")
                try:
                    self._send(OP_CLOSE, data[:125])
                except OSError:
                    pass
                raise WebSocketClosed(self.close_code, self.close_reason)
            if opcode in (OP_TEXT, OP_BINARY):
                if started:
                    raise ConnectionError("new message before fragment finished")
                started, payload = True, data
            elif opcode == OP_CONT:
                if not started:
                    raise ConnectionError("continuation without a message")
                payload += data
            else:
                raise ConnectionError(f"unknown opcode {opcode}")
            if fin:
                return payload.decode("utf-8")

    def _read_header(self):
        while True:
            parsed = decode_frame_header(self._buf)
            if parsed is not None:
                fin, opcode, length, mask_key, hlen = parsed
                self._buf = self._buf[hlen:]
                return fin, opcode, length, mask_key, hlen
            chunk = self.sock.recv(65536)
            if not chunk:
                raise WebSocketClosed(self.close_code, self.close_reason)
            self._buf += chunk

    def close(self, code: int = 1000, reason: str = "client disconnect") -> None:
        try:
            self._send(OP_CLOSE, struct.pack(">H", code) + reason.encode()[:123])
        except OSError:
            pass
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self.sock.close()
