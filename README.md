# restless-client (Python)

A Python client for the **Restless Protocol** v1 — subscribe to state,
the server pushes diffs; writes are named actions with idempotency keys;
one WebSocket carries everything. No REST, no cache, no polling.

> Not affiliated with ReadMe's Restless (restless.ai).

**Status: published proof (v0.1.0), not on PyPI.** This package was
built stranger-test style from the Restless Protocol `SPEC.md` and
`docs/languages/python.md` alone (no reference-client source), to prove
the spec is implementable in Python. It is published at
[github.com/GeltraxGT/restless-python](https://github.com/GeltraxGT/restless-python);
install from source (`pip install git+https://github.com/GeltraxGT/restless-python`
or clone and use `PYTHONPATH=src`). It is **not on PyPI**.
Distribution name is `restless-client` (never bare `restless` — that
PyPI name is taken); the import package is `restless_client`.

Python 3.12+, **standard library only, zero dependencies** — the
WebSocket client (RFC 6455 handshake/framing, client masking,
ping/pong, close, fragmentation reassembly, `ws://` and `wss://` via
`ssl`) is implemented in-tree.

## API

```python
from restless_client import RestlessClient

client = RestlessClient("ws://127.0.0.1:4731/restless", token="demo")

def render(board):
    print(board["count"], "tasks,", board["open"], "open")

client.live("tasks", {}, render)        # snapshot, then diffs; may
                                        # be called before connect()
resumed = client.connect()              # hello/auth -> welcome
                                        # (subscriptions piggybacked)
result = client.call("create", {"title": "Ship it"}, timeout=5)
                                        # blocks for the ack; the diff
                                        # lands in render() first
rtt = client.ping()                     # seconds

client.disconnect()                     # keeps session/subs/outbox
fut = client.call("toggle", {"id": "t2"}, wait=False)
                                        # queued offline, key fixed now
client.connect()                        # resume replay + outbox flush
result = fut.result(timeout=5)          # exactly-once via server dedupe
client.close()
```

- `live(query, args, callback)` → `Subscription` (`.state`,
  `.unsubscribe()`). The callback runs on the reader thread with a deep
  copy of the replica; exceptions in it are captured to
  `client.errors` / `on_error`, never kill the reader.
- `call(name, args, timeout=…, wait=True, idempotency_key=None)` →
  ack result, or a `concurrent.futures.Future` with `wait=False`.
  Server `error` frames raise `RestlessError` (`.code`, `.message`).
  While disconnected, calls queue in the offline outbox and flush FIFO
  on reconnect with unchanged ids/idempotency keys.
- `connect()` → `resumed: bool`. On reconnect it presents
  `sessionId` + `lastSeq` + `resumeToken`; missed frames replay after
  the welcome, or a fresh session re-snapshots every subscription.
- Negotiates `piggyback` + `batch` + `compression: "zlib"` +
  `bulkSnapshot` capabilities and handles `batch`/`compressed` frames
  and snapshot-replaces-replica at any time.

## Demo

Against the reference demo server (`npm run demo` in the Restless
Protocol repo, token `demo`):

```bash
python3 examples/demo.py            # PASS lines, exits non-zero on failure
```

## Tests

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -v
# E2E (reference server running):
RESTLESS_E2E_URL=ws://127.0.0.1:4731/restless \
    PYTHONPATH=src python3 -m unittest tests.test_e2e -v
```

Unit tests cover the frame codec, patch application (`set`/`delete`/
`splice`, purity, invalid-op rejection), outbox/idempotency logic, and
batch/compressed frame handling. The E2E test covers snapshot,
second-client live diff, action ack, duplicate-key dedupe, ping,
disconnect→resume replay, offline-queue flush exactly-once, and
auth/not-found error paths.

The protocol conformance vectors (`conformance/vectors/protocol-v1.json`
in the Restless Protocol repo) test **servers** over raw frames; there
is no client target in that harness, so this client is verified by E2E
against the reference server instead. See `SPEC-GAPS.md` for every
ambiguity hit while implementing from the spec.

## Honest limits

Implemented and tested: connect/auth, piggybacked subscriptions,
snapshot+diff replicas, actions with offline outbox + idempotency,
disconnect/resume replay, ping, batch + compressed frame decoding,
bulk-snapshot substitution (accepting snapshot any time), `ws://`,
frame fragmentation reassembly (unit-level).

Not implemented / not verified:

- **No optimistic overlay, no HTTP bootstrap, no edge boot
  (`bootSeq`)** — replicas render only authoritative server state.
- **No disk-persisted outbox** — the queue is in-memory; a process
  restart loses queued actions (their futures with it).
- **No automatic reconnect** — `disconnect()`/drops are explicit;
  call `connect()` again to resume (backoff is the caller's policy).
- **Synchronous API only** — no `asyncio` variant; callbacks run on a
  background reader thread, `call()` blocks the calling thread.
- **`wss://` is code-complete but UNVERIFIED** against a TLS server
  (verified over plain `ws://` on loopback only); certificate
  verification stays on by default.
- **Compressed frames are unit-tested, not observed live** — the demo
  server negotiated zlib and sent `batch` frames during E2E, but no
  frame crossed the 1024-byte compression threshold in the test flow.
- No per-call retry timer: a call whose ack never arrives blocks until
  its `timeout` (or forever with `timeout=None`).

## License

MIT — see `LICENSE`.
