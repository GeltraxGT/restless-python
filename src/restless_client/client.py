"""Restless Protocol v1 client for Python (stdlib only).

Implemented from SPEC.md + docs/languages/python.md of the Restless
Protocol project. Synchronous API with a background reader thread:

    from restless_client import RestlessClient

    client = RestlessClient("ws://127.0.0.1:4731/restless", token="demo")
    client.live("tasks", {}, render)     # callback(state) on snapshot+diffs
    client.connect()
    result = client.call("create", {"title": "Ship it"})  # blocks for ack

``call()`` while disconnected queues in the offline outbox (stable
idempotency key) and flushes on the next ``connect()``; with
``wait=False`` it returns a ``concurrent.futures.Future`` instead.
``disconnect()`` keeps subscriptions/outbox/session so the next
``connect()`` attempts resume (sessionId + lastSeq + resumeToken).
"""
from __future__ import annotations

import base64
import copy
import itertools
import json
import ssl
import threading
import time
import uuid
import zlib
from concurrent.futures import Future
from typing import Any, Callable

from ._ws import WebSocket, WebSocketClosed
from .patch import PatchError, apply_patch

PROTOCOL_VERSION = 1


class RestlessError(Exception):
    """A server ``error`` frame (or a fatal pre-welcome failure)."""

    def __init__(self, code: str, message: str = "", frame_id: str | None = None):
        super().__init__(f"{code}: {message}" if message else code)
        self.code, self.message, self.frame_id = code, message, frame_id


class Subscription:
    def __init__(self, client: "RestlessClient", sub_id: str, query: str,
                 args: Any, callback: Callable[[Any], None]):
        self._client, self.id, self.query = client, sub_id, query
        self.args, self.callback = args, callback
        self.state: Any = None
        self.has_state = False

    def unsubscribe(self) -> None:
        self._client._unsubscribe(self.id)


class RestlessClient:
    def __init__(self, url: str, token: str | None = None, *,
                 timeout: float = 10.0,
                 on_error: Callable[[RestlessError], None] | None = None,
                 ssl_context: ssl.SSLContext | None = None):
        self.url, self.token, self.timeout = url, token, timeout
        self.on_error = on_error
        self._ssl_context = ssl_context
        self._ws: WebSocket | None = None
        self._reader: threading.Thread | None = None
        self._lock = threading.RLock()
        self._ids = itertools.count(1)
        self._subs: dict[str, Subscription] = {}
        # Outbox: every in-flight/queued action frame, FIFO, removed only
        # on ack/error (SPEC.md: Offline outbox). Futures survive drops.
        self._outbox: list[dict] = []
        self._pending: dict[str, Future] = {}
        self._pings: dict[float, Future] = {}
        self.session_id: str | None = None
        self.resume_token: str | None = None
        self.last_seq = 0
        self.resumed: bool | None = None
        self.welcome: dict | None = None
        self.errors: list[RestlessError] = []

    # -- public API -------------------------------------------------------
    @property
    def connected(self) -> bool:
        return self._ws is not None

    @property
    def outbox(self) -> list[dict]:
        """Copy of queued/in-flight action frames (for inspection/tests)."""
        with self._lock:
            return copy.deepcopy(self._outbox)

    def connect(self) -> bool:
        """Open the socket, hello, process welcome. Returns ``resumed``."""
        with self._lock:
            if self._ws is not None:
                raise RuntimeError("already connected")
            ws = WebSocket(self.url, timeout=self.timeout,
                           ssl_context=self._ssl_context)
            hello: dict[str, Any] = {
                "type": "hello", "protocol": PROTOCOL_VERSION,
                # Extended hello (resumeToken) opting into batch/compressed/
                # bulk handling, which this client implements.
                "capabilities": {"piggyback": True, "batch": True,
                                 "compression": "zlib", "bulkSnapshot": True},
            }
            if self.token is not None:
                hello["token"] = self.token
            if self.session_id is not None:
                hello["sessionId"] = self.session_id
                hello["lastSeq"] = self.last_seq
                if self.resume_token:
                    hello["resumeToken"] = self.resume_token
            if self._subs:
                hello["subscriptions"] = [
                    {"id": s.id, "query": s.query, "args": s.args}
                    for s in self._subs.values()]
            try:
                ws.send_text(json.dumps(hello))
                welcome = self._recv_frame(ws)
                # A compressed welcome is legal for negotiated sessions.
                welcome = self._unwrap(welcome)
                if welcome.get("type") == "error":
                    raise RestlessError(welcome.get("code", "internal"),
                                        welcome.get("message", ""))
                if welcome.get("type") != "welcome":
                    raise ConnectionError(f"expected welcome, got {welcome!r}")
            except BaseException:
                ws.close()
                raise
            self._ws = ws
            self.welcome = welcome
            self.session_id = welcome["sessionId"]
            self.resume_token = welcome.get("resumeToken", self.resume_token)
            self.resumed = bool(welcome["resumed"])
            if not self.resumed:
                # Fresh session: seq restarts; piggyback snapshots (below)
                # or a re-subscribe fallback rebuild every replica.
                self.last_seq = welcome.get("seq", 0)
                for sub in self._subs.values():
                    sub.state, sub.has_state = None, False
            # Welcome snapshots/diffs apply before any replayed frame.
            for frame in welcome.get("snapshots", []):
                self._apply_data(frame, emit=True)
            for frame in welcome.get("diffs", []):
                self._apply_data(frame, emit=True)
            for frame in welcome.get("subscriptionErrors", []):
                self._report_error(frame)
            if "snapshots" not in welcome and self._subs:
                # Old server ignored piggyback: fall back to subscribe.
                # (On resume, surviving subs need no snapshot; replay covers.)
                if not self.resumed:
                    for sub in self._subs.values():
                        self._send_subscribe(sub)
            self._reader = threading.Thread(
                target=self._read_loop, args=(ws,), daemon=True,
                name="restless-reader")
            self._reader.start()
            # Flush the offline outbox FIFO, ids + idempotency keys unchanged.
            for frame in list(self._outbox):
                self._send(frame)
            return self.resumed

    def disconnect(self) -> None:
        """Close the socket; keep session/subscriptions/outbox for resume."""
        with self._lock:
            ws, self._ws = self._ws, None
        if ws is not None:
            ws.close(1000, "client disconnect")

    def close(self) -> None:
        """Disconnect and reject pending call/ping futures."""
        self.disconnect()
        with self._lock:
            pending, self._pending = self._pending, {}
            pings, self._pings = self._pings, {}
            self._outbox.clear()
        for fut in list(pending.values()) + list(pings.values()):
            if not fut.done():
                fut.set_exception(RestlessError("closed", "client closed"))

    def live(self, query: str, args: Any = None,
             callback: Callable[[Any], None] | None = None) -> Subscription:
        """Subscribe to a live query; callback(state) on snapshot + diffs.

        May be called before ``connect()`` (piggybacked on hello) or after.
        The callback receives a deep copy; mutating it is safe.
        """
        if callback is None:
            raise TypeError("live() requires a callback")
        with self._lock:
            sub = Subscription(self, f"s{next(self._ids)}-{uuid.uuid4().hex[:6]}",
                               query, {} if args is None else args, callback)
            self._subs[sub.id] = sub
            if self._ws is not None:
                self._send_subscribe(sub)
            return sub

    # Alias matching the raw-frame vocabulary in python.md.
    subscribe = live

    def call(self, name: str, args: Any = None, *,
             timeout: float | None = None, wait: bool = True,
             idempotency_key: str | None = None):
        """Invoke an action. Blocks for the ack result by default.

        While disconnected the action queues in the outbox and (if
        ``wait``) blocks until a later ``connect()`` flushes it and the
        ack arrives, or ``timeout`` expires. The idempotency key is fixed
        when first queued and reused on every flush, so a duplicate send
        still runs the handler once (server dedupe).
        """
        frame = {"type": "action",
                 "id": f"a{next(self._ids)}-{uuid.uuid4().hex[:6]}",
                 "name": name, "args": {} if args is None else args,
                 "idempotencyKey": idempotency_key or uuid.uuid4().hex}
        fut: Future = Future()
        with self._lock:
            self._outbox.append(frame)
            self._pending[frame["id"]] = fut
            if self._ws is not None:
                try:
                    self._send(frame)
                except OSError:
                    pass  # stays in outbox; flushed on reconnect
        if not wait:
            return fut
        return fut.result(timeout=timeout)

    def ping(self, timeout: float | None = 5.0) -> float:
        """Send ping, wait for pong; returns round-trip seconds."""
        if self._ws is None:
            raise RuntimeError("not connected")
        t = time.time() * 1000 + uuid.uuid4().int % 1000 / 1000.0
        fut: Future = Future()
        with self._lock:
            self._pings[t] = fut
        start = time.monotonic()
        self._send({"type": "ping", "t": t})
        fut.result(timeout=timeout)
        return time.monotonic() - start

    # -- internals --------------------------------------------------------
    def _unsubscribe(self, sub_id: str) -> None:
        with self._lock:
            self._subs.pop(sub_id, None)
            if self._ws is not None:
                self._send({"type": "unsubscribe", "id": sub_id})

    def _send_subscribe(self, sub: Subscription) -> None:
        self._send({"type": "subscribe", "id": sub.id,
                    "query": sub.query, "args": sub.args})

    def _send(self, frame: dict) -> None:
        ws = self._ws
        if ws is None:
            raise ConnectionError("not connected")
        ws.send_text(json.dumps(frame))

    @staticmethod
    def _recv_frame(ws: WebSocket) -> dict:
        frame = json.loads(ws.recv_text())
        if not isinstance(frame, dict):
            raise ConnectionError(f"non-object frame: {frame!r}")
        return frame

    def _unwrap(self, frame: dict) -> dict:
        while frame.get("type") == "compressed":
            raw = zlib.decompress(base64.b64decode(frame["data"]))
            frame = json.loads(raw.decode("utf-8"))
        return frame

    def _read_loop(self, ws: WebSocket) -> None:
        try:
            while True:
                self._handle(self._recv_frame(ws))
        except (WebSocketClosed, ConnectionError, OSError, ValueError):
            pass
        finally:
            with self._lock:
                if self._ws is ws:
                    self._ws = None

    def _handle(self, frame: dict) -> None:
        frame = self._unwrap(frame)
        kind = frame.get("type")
        if kind == "batch":
            # Apply every inner frame, emit once per affected subscription
            # with its final state; acks settle after those emits.
            touched: dict[str, Subscription] = {}
            acks = []
            for inner in frame.get("frames", []):
                inner = self._unwrap(inner)
                if inner.get("type") == "ack":
                    acks.append(inner)
                else:
                    sub = self._apply_data(inner, emit=False)
                    if sub is not None:
                        touched[sub.id] = sub
            for sub in touched.values():
                self._emit(sub)
            for ack in acks:
                self._apply_data(ack, emit=True)
            if isinstance(frame.get("seq"), (int, float)):
                self.last_seq = max(self.last_seq, frame["seq"])
        elif kind in ("snapshot", "diff", "ack"):
            self._apply_data(frame, emit=True)
        elif kind == "error":
            self._report_error(frame)
        elif kind == "pong":
            with self._lock:
                fut = self._pings.pop(frame.get("t"), None)
            if fut is not None and not fut.done():
                fut.set_result(frame.get("t"))
        # Unknown/unparseable server frames are silently ignored (SPEC).

    def _apply_data(self, frame: dict, *, emit: bool) -> Subscription | None:
        kind, fid = frame.get("type"), frame.get("id")
        sub = None
        if kind == "snapshot":
            with self._lock:
                sub = self._subs.get(fid)
                if sub is not None:
                    sub.state = copy.deepcopy(frame.get("data"))
                    sub.has_state = True
        elif kind == "diff":
            with self._lock:
                sub = self._subs.get(fid)
                if sub is not None and sub.has_state:
                    try:
                        sub.state = apply_patch(sub.state, frame["patch"])
                    except PatchError:
                        # Replica diverged: re-subscribe for a fresh snapshot.
                        sub.has_state = False
                        if self._ws is not None:
                            self._send_subscribe(sub)
                        sub = None
                elif sub is not None:
                    sub = None  # no base yet; snapshot/resync will rebuild
        elif kind == "ack":
            with self._lock:
                self._outbox = [f for f in self._outbox if f["id"] != fid]
                fut = self._pending.pop(fid, None)
            if fut is not None and not fut.done():
                fut.set_result(copy.deepcopy(frame.get("result")))
        # Advance lastSeq only as frames are applied — never to
        # welcome.seq on a resumed session (replay is still to come).
        seq = frame.get("seq")
        if isinstance(seq, (int, float)) and not isinstance(seq, bool):
            self.last_seq = max(self.last_seq, seq)
        if emit and sub is not None:
            self._emit(sub)
        return sub

    def _emit(self, sub: Subscription) -> None:
        try:
            sub.callback(copy.deepcopy(sub.state))
        except Exception as exc:  # a bad callback must not kill the reader
            self._record(RestlessError("callback", repr(exc), sub.id))

    def _report_error(self, frame: dict) -> None:
        err = RestlessError(frame.get("code", "internal"),
                            frame.get("message", ""), frame.get("id"))
        with self._lock:
            fid = frame.get("id")
            fut = self._pending.pop(fid, None) if fid else None
            if fut is not None:
                self._outbox = [f for f in self._outbox if f["id"] != fid]
        if fut is not None and not fut.done():
            fut.set_exception(err)
        else:
            self._record(err)

    def _record(self, err: RestlessError) -> None:
        self.errors.append(err)
        if self.on_error is not None:
            try:
                self.on_error(err)
            except Exception:
                pass
