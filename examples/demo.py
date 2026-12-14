"""Demo CLI: python3 examples/demo.py [ws://127.0.0.1:4731/restless]

Against the reference demo server (`npm run demo`, token "demo").
Prints PASS lines; exits non-zero on the first failure.
"""
import os
import sys
import time
import uuid

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from restless_client import RestlessClient  # noqa: E402

URL = sys.argv[1] if len(sys.argv) > 1 else "ws://127.0.0.1:4731/restless"
tag = uuid.uuid4().hex[:8]


def wait_for(predicate, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return predicate()


def check(name, ok):
    print(f"{'PASS' if ok else 'FAIL'} {name}")
    if not ok:
        sys.exit(1)


a_states, b_states = [], []
a = RestlessClient(URL, token="demo")
b = RestlessClient(URL, token="demo")
a.live("tasks", {}, a_states.append)
b.live("tasks", {}, b_states.append)

check("connect + piggyback snapshot", a.connect() is False
      and wait_for(lambda: bool(a_states)))
base = a_states[-1]["count"]
print(f"     board count={base} open={a_states[-1]['open']}")
check("second client snapshot", b.connect() is False
      and wait_for(lambda: bool(b_states)))
check("ping/pong", a.ping() >= 0)

result = a.call("create", {"title": f"demo-{tag}"}, timeout=5)
check("action ack", "task" in result)
check("live diff on second client",
      wait_for(lambda: b_states[-1]["count"] == base + 1))

a.disconnect()
time.sleep(0.2)
b.call("create", {"title": f"demo-{tag}-missed"}, timeout=5)
check("disconnect -> resume replay", a.connect() is True
      and wait_for(lambda: a_states[-1]["count"] == base + 2))

a.disconnect()
time.sleep(0.2)
fut = a.call("create", {"title": f"demo-{tag}-offline"}, wait=False)
check("offline queue holds action", len(a.outbox) == 1 and not fut.done())
a.connect()
check("offline flush ack", "task" in fut.result(timeout=5))
check("offline flush exactly once",
      wait_for(lambda: a_states[-1]["count"] == base + 3)
      and [t["title"] for t in a_states[-1]["tasks"]]
      .count(f"demo-{tag}-offline") == 1)

a.close()
b.close()
print("ALL PASS")
