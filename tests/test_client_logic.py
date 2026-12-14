import base64
import json
import unittest
import zlib

from restless_client import RestlessClient, RestlessError


class TestOutboxLogic(unittest.TestCase):
    def test_offline_call_queues_with_stable_key(self):
        c = RestlessClient("ws://127.0.0.1:1/restless", token="demo")
        fut = c.call("create", {"title": "x"}, wait=False)
        self.assertFalse(fut.done())
        (frame,) = c.outbox
        self.assertEqual(frame["type"], "action")
        self.assertTrue(frame["idempotencyKey"])
        # A second logical call gets a different id and key.
        c.call("create", {"title": "x"}, wait=False)
        ids = [f["id"] for f in c.outbox]
        keys = [f["idempotencyKey"] for f in c.outbox]
        self.assertEqual(len(set(ids)), 2)
        self.assertEqual(len(set(keys)), 2)

    def test_explicit_idempotency_key_kept(self):
        c = RestlessClient("ws://127.0.0.1:1/restless")
        c.call("create", {}, wait=False, idempotency_key="fixed-key")
        self.assertEqual(c.outbox[0]["idempotencyKey"], "fixed-key")

    def test_ack_clears_outbox_and_resolves(self):
        c = RestlessClient("ws://127.0.0.1:1/restless")
        fut = c.call("create", {}, wait=False)
        fid = c.outbox[0]["id"]
        c._handle({"type": "ack", "id": fid, "result": {"ok": 1}, "seq": 3})
        self.assertEqual(fut.result(timeout=1), {"ok": 1})
        self.assertEqual(c.outbox, [])
        self.assertEqual(c.last_seq, 3)

    def test_error_clears_outbox_and_rejects(self):
        c = RestlessClient("ws://127.0.0.1:1/restless")
        fut = c.call("fail", {}, wait=False)
        fid = c.outbox[0]["id"]
        c._handle({"type": "error", "id": fid, "code": "conflict",
                   "message": "nope"})
        with self.assertRaises(RestlessError) as ctx:
            fut.result(timeout=1)
        self.assertEqual(ctx.exception.code, "conflict")
        self.assertEqual(c.outbox, [])

    def test_close_rejects_pending(self):
        c = RestlessClient("ws://127.0.0.1:1/restless")
        fut = c.call("create", {}, wait=False)
        c.close()
        with self.assertRaises(RestlessError):
            fut.result(timeout=1)


class TestFrameHandling(unittest.TestCase):
    def _client_with_sub(self):
        seen = []
        c = RestlessClient("ws://127.0.0.1:1/restless")
        sub = c.live("tasks", {}, seen.append)
        return c, sub, seen

    def test_snapshot_then_diff_emits(self):
        c, sub, seen = self._client_with_sub()
        c._handle({"type": "snapshot", "id": sub.id, "query": "tasks",
                   "args": {}, "data": {"count": 1}, "seq": 1})
        c._handle({"type": "diff", "id": sub.id, "seq": 2,
                   "patch": [{"op": "set", "path": ["count"], "value": 2}]})
        self.assertEqual(seen, [{"count": 1}, {"count": 2}])
        self.assertEqual(c.last_seq, 2)

    def test_snapshot_replaces_replica_any_time(self):
        c, sub, seen = self._client_with_sub()
        c._handle({"type": "snapshot", "id": sub.id, "data": {"a": 1}, "seq": 1})
        c._handle({"type": "snapshot", "id": sub.id, "data": {"b": 2}, "seq": 5})
        self.assertEqual(seen[-1], {"b": 2})

    def test_batch_emits_once_with_final_state(self):
        c, sub, seen = self._client_with_sub()
        c._handle({"type": "snapshot", "id": sub.id, "data": {"n": 0}, "seq": 1})
        c._handle({"type": "batch", "seq": 3, "frames": [
            {"type": "diff", "id": sub.id, "seq": 2,
             "patch": [{"op": "set", "path": ["n"], "value": 1}]},
            {"type": "diff", "id": sub.id, "seq": 3,
             "patch": [{"op": "set", "path": ["n"], "value": 2}]},
        ]})
        self.assertEqual(seen, [{"n": 0}, {"n": 2}])  # one emit, final state
        self.assertEqual(c.last_seq, 3)

    def test_compressed_frame_unwrapped(self):
        c, sub, seen = self._client_with_sub()
        inner = {"type": "snapshot", "id": sub.id, "data": {"x": "y" * 50},
                 "seq": 1}
        data = base64.b64encode(zlib.compress(json.dumps(inner).encode()))
        c._handle({"type": "compressed", "seq": 1, "encoding": "zlib",
                   "data": data.decode()})
        self.assertEqual(seen, [{"x": "y" * 50}])

    def test_unknown_frames_and_ids_ignored_but_seq_advances(self):
        c, sub, seen = self._client_with_sub()
        c._handle({"type": "mystery", "seq": 9})
        c._handle({"type": "snapshot", "id": "unknown", "data": {}, "seq": 10})
        self.assertEqual(seen, [])
        self.assertEqual(c.last_seq, 10)

    def test_callback_exception_does_not_kill_client(self):
        c = RestlessClient("ws://127.0.0.1:1/restless")
        sub = c.live("tasks", {}, lambda state: 1 / 0)
        c._handle({"type": "snapshot", "id": sub.id, "data": {}, "seq": 1})
        self.assertEqual(len(c.errors), 1)


if __name__ == "__main__":
    unittest.main()
