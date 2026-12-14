# Spec gaps / ambiguities hit (stranger test, 2026-12-14)

Implemented only from `SPEC.md` + `docs/languages/python.md` of the
Restless Protocol repo. **No blocking gaps** — the headline result,
same as the Go proof: the spec was sufficient to build a working
client that passes E2E against the reference server on the first run.
Everything below was resolvable by a stated assumption.

## Non-blocking ambiguities

1. **Conformance vectors test servers only.** `conformance/README.md`
   + `vectors/protocol-v1.json` replay raw frames against a server
   fixture; there is no client target, so a new client cannot run the
   vectors against itself. Assumed: E2E against the reference server
   is the client proof. (Also: the conformance README's ordering note
   — "replays the missed frames, then answers welcome" vs welcome-first
   — is stale relative to current `SPEC.md`, which specifies
   welcome-first. Followed SPEC.md; E2E confirmed welcome-first.)
2. **Sync vs async API is unspecified.** python.md's planned SDK is
   `await client.call(...)`, its verified raw client is a blocking
   `pump()`. Nothing pins callback threading, blocking semantics, or
   timeouts. Assumed: synchronous API + background reader thread,
   `call(wait=False)` returning a `Future` as the async escape hatch.
3. **`lastSeq` vs `welcome.seq` tension.** SPEC.md ordering says track
   `lastSeq = max(...)` including welcome snapshot/diff seqs; python.md
   warns never to advance to `welcome.seq` on a resumed session
   (replay not yet applied). Read together they are consistent, but a
   stranger could implement either. Assumed: advance only as data
   frames are applied; fresh session seeds from `welcome.seq`.
4. **Which reference-client features are required?** Optimistic
   overlay, HTTP bootstrap, edge boot, disk outbox, and auto-reconnect
   with backoff are described as reference-client behaviour; the spec
   never says which a conforming client must have. Assumed: all
   optional; core = subscribe/diff/action/outbox/resume/ping.
   Auto-reconnect in particular: close-code table describes the
   reference client's policy, not a requirement — this client
   reconnects only when told.
5. **Error surfacing for subscriptions.** A `live()` that fails
   (`not_found`/`forbidden`) has no specified client-side channel
   (callback? exception? error handler?). Assumed: `on_error` hook +
   `client.errors` list; action errors reject that call.
6. **Compressed welcome.** SPEC.md lists `welcome` among frames a
   `compressed` frame may wrap, but the client flow (hello → welcome)
   never says to unwrap before checking the type. Assumed: unwrap
   first, always. (Not observed live; unit-tested.)
7. **WebSocket-layer musts are implicit.** SPEC.md says RFC 6455 and
   lists close codes; masking, `Sec-WebSocket-Accept` validation,
   ping→pong, and fragmentation are only in python.md's pitfalls.
   Assumed: full RFC 6455 client behaviour.
8. **Diff with no replica base** (unknown id, or after a patch failure)
   is only partly specified: unknown ids are dropped with `seq`
   advancing; a diverged replica must re-subscribe. Assumed the same
   re-subscribe for a known subscription with no base state.
9. **Ping `t` exact-equality matching** with float timestamps relies
   on JSON float round-tripping; SPEC.md notes the reference client
   matches by exact equality. Python's `json` round-trips doubles, and
   E2E ping worked — but an integer/microsecond `t` would be a safer
   spec recommendation for other languages.
10. **Demo fixture shapes live outside SPEC.md.** The E2E target
    (`tasks`/`create`/`toggle`, token `demo`, port 4731) is documented
    only in python.md/README, and initial board state is not
    guaranteed fresh. Assumed: relative-count assertions, unique
    titles per run.
11. **Callback exceptions, call/ping timeouts** — unspecified.
    Assumed: capture callback errors without killing the reader;
    caller-supplied timeouts, no built-in call timeout (matching the
    reference client's stated no-timeout behaviour).

## Blocking gaps

None.
