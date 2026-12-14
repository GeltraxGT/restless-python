"""E2E against the reference Node demo server (tasks/create/toggle,
token "demo"). Skipped unless RESTLESS_E2E_URL is set, e.g.:

    (cd <restless clone> && npm run demo) &
    RESTLESS_E2E_URL=ws://127.0.0.1:4731/restless \
        PYTHONPATH=src python3 -m unittest tests.test_e2e -v
"""
import os
import time
import unittest
import uuid

from restless_client import RestlessClient, RestlessError

URL = os.environ.get("RESTLESS_E2E_URL")


def wait_for(predicate, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return predicate()


@unittest.skipUnless(URL, "RESTLESS_E2E_URL not set")
class TestReferenceServerE2E(unittest.TestCase):
    def setUp(self):
        self.tag = uuid.uuid4().hex[:8]
        self.a_states, self.b_states = [], []
        self.a = RestlessClient(URL, token="demo")
        self.b = RestlessClient(URL, token="demo")
        self.a.live("tasks", {}, self.a_states.append)
        self.b.live("tasks", {}, self.b_states.append)

    def tearDown(self):
        self.a.close()
        self.b.close()

    def test_full_flow(self):
        # Snapshot via piggybacked hello.
        self.assertFalse(self.a.connect())
        self.assertTrue(wait_for(lambda: self.a_states))
        base = self.a_states[-1]["count"]
        self.assertFalse(self.b.connect())
        self.assertTrue(wait_for(lambda: self.b_states))

        # Ping/pong.
        self.assertGreaterEqual(self.a.ping(), 0)

        # Action ack + live diff on the second client.
        result = self.a.call("create", {"title": f"e2e-{self.tag}-1"},
                             timeout=5)
        self.assertIn("task", result)
        self.assertTrue(wait_for(
            lambda: self.b_states[-1]["count"] == base + 1))
        self.assertTrue(wait_for(
            lambda: self.a_states[-1]["count"] == base + 1))

        # Duplicate idempotency key: same result, handler runs once.
        key = f"dup-{self.tag}"
        r1 = self.a.call("create", {"title": f"e2e-{self.tag}-dup"},
                         timeout=5, idempotency_key=key)
        r2 = self.a.call("create", {"title": f"e2e-{self.tag}-dup"},
                         timeout=5, idempotency_key=key)
        self.assertEqual(r1, r2)
        self.assertTrue(wait_for(
            lambda: self.a_states[-1]["count"] == base + 2))
        time.sleep(0.3)
        self.assertEqual(self.a_states[-1]["count"], base + 2)

        # Disconnect -> mutate from B -> resume replays the missed diff.
        self.a.disconnect()
        time.sleep(0.2)
        self.b.call("create", {"title": f"e2e-{self.tag}-missed"}, timeout=5)
        self.assertTrue(self.a.connect())  # resumed=True
        self.assertTrue(wait_for(
            lambda: self.a_states[-1]["count"] == base + 3))

        # Offline queue: queued while disconnected, flushed exactly once.
        self.a.disconnect()
        time.sleep(0.2)
        fut = self.a.call("create", {"title": f"e2e-{self.tag}-offline"},
                          wait=False)
        self.assertEqual(len(self.a.outbox), 1)
        self.assertTrue(self.a.connect())
        self.assertIn("task", fut.result(timeout=5))
        self.assertTrue(wait_for(
            lambda: self.a_states[-1]["count"] == base + 4))
        time.sleep(0.3)
        titles = [t["title"] for t in self.a_states[-1]["tasks"]]
        self.assertEqual(titles.count(f"e2e-{self.tag}-offline"), 1)
        self.assertEqual(self.a.outbox, [])


    def test_auth_and_error_paths(self):
        with self.assertRaises(RestlessError) as ctx:
            RestlessClient(URL, token="wrong-token").connect()
        self.assertEqual(ctx.exception.code, "unauthorized")
        self.a.connect()
        with self.assertRaises(RestlessError) as ctx:
            self.a.call("nope-action", {}, timeout=5)
        self.assertEqual(ctx.exception.code, "not_found")
        self.a.live("nope-query", {}, lambda state: None)
        self.assertTrue(wait_for(
            lambda: any(e.code == "not_found" for e in self.a.errors)))


if __name__ == "__main__":
    unittest.main()
