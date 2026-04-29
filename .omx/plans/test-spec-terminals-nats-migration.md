# Test Spec — Terminals NATS Migration

Date: 2026-04-27

## Verification floor

### Foundation
- service boots with NATS disabled,
- service boots with NATS enabled,
- proxy and policy routes remain reachable.

### Registration
- healthy orchestrator record is published,
- stale records age out,
- capability metadata reflects backend type.

### Request/reply control plane
- ensure/get/delete/touch operations work over NATS,
- no-responder and timeout behavior is explicit,
- policy-scoped resolution stays deterministic.

### Durable lifecycle events
- provision/fail/delete/reap/reconcile events are published durably,
- restart does not lose important lifecycle state transitions.

### Proxy compatibility floor
- HTTP proxy remains functional,
- WebSocket terminal proxy remains functional,
- NATS control-path failure does not silently route to stale state.

## Suggested future test slices
- backend control-plane helpers
- registry freshness/routing tests
- request/reply handler tests
- idle reaper + reconciliation event tests
- live smoke with one proxy edge and one backend owner instance

## Verification update — 2026-04-27

Completed for first-wave foundation:

- `python3 -m compileall terminals/config.py terminals/main.py terminals/nats_runtime.py`
- direct unit invocation of `tests/test_nats_runtime.py` record-shape assertion

Blocked/not run:

- `python3 -m pytest ...` because pytest is not installed in the current shell environment.
- live NATS registry smoke is still pending.

## Verification update — 2026-04-27 control-plane slice

Completed for request/reply control-plane foundation:

- `python3 -m compileall terminals/config.py terminals/main.py terminals/nats_runtime.py terminals/backends/base.py terminals/backends/kubernetes_operator.py tests/test_nats_runtime.py`
- `python3 tests/test_nats_runtime.py`

Focused test coverage added:

- service record advertises ensure/route/touch/delete subjects
- ensure handler delegates to `backend.ensure_terminal(...)` and replies with terminal route data
- route handler uses lookup only and does not provision
- route handler reports missing terminals explicitly
- touch handler delegates to `backend.touch_activity(...)`
- delete handler delegates to `backend.teardown(...)` and clears tracked local maps when user/policy are provided
- malformed JSON receives an explicit `bad_request` response

Blocked/not run:

- `python3 -m pytest tests/test_nats_runtime.py` because pytest is not installed in the current shell environment.
- live NATS request/reply smoke because no broker endpoint/credentials were provided for this lane.

## Ralph verification update — 2026-04-27

Additional verification completed:

- compileall passed for settings, app wiring, NATS runtime, backend lookup changes, and tests
- plain Python test runner passed
- pytest via the Open WebUI venv reported `7 passed`
- app import smoke via the Open WebUI venv succeeded

Remaining live verification gap: broker-backed ensure/route/touch/delete smoke.

## Live NATS smoke update — 2026-04-27

Temporary broker smoke passed for registry KV publication and Core NATS ensure request/reply using the NATS runtime module with a fake backend.

## Architect-fix verification update — 2026-04-27

- Queue-group regression added: only `ensure` is queue-grouped; `route`, `touch`, and `delete` are unqueued owner-discovery subjects.
- Post-fix pytest via Open WebUI venv reports `8 passed`.
- Temporary broker smoke passed for `ensure` and `route` after the subscription-model change.

## Architect-fix update 2 — 2026-04-27

- Added target-instance mismatch regression tests for route/touch/delete.
- Post-fix compileall, plain Python tests, pytest (`10 passed`), and live broker smoke passed.
