# PRD — Terminals NATS Migration

Date: 2026-04-27
Branch: `feat/nats-00-planning`

## Problem

`terminals` already acts as an orchestration layer for per-user Open Terminal instances, but it is still primarily an HTTP/WebSocket proxy plus local backend lifecycle owner. It lacks a NATS-native control plane for multi-instance coordination, distributed route resolution, and runtime freshness/ownership metadata.

## Goal

Make `terminals` a NATS-aware orchestration service whose edge/proxy surface can stay HTTP/WebSocket while lifecycle control, registry state, and distributed coordination move onto a NATS control plane.

## Current grounding

Primary touchpoints:
- app lifecycle in `terminals/main.py`
- proxy/WebSocket edge in `terminals/routers/proxy.py`
- backend abstraction + idle reaper in `terminals/backends/base.py`
- Docker/Kubernetes/Kubernetes-operator backends in `terminals/backends/*`
- policy CRUD in `terminals/routers/policy.py`
- config in `terminals/config.py`

## Best-fit NATS roles

- Core NATS request/reply for lifecycle control and route resolution
- JetStream events/jobs for durable lifecycle/audit/reconciliation activity
- KV registry for terminal-instance freshness, routeability, and backend capability summaries

## Non-goals

- moving raw proxied terminal WebSocket bytes onto NATS in v1,
- replacing backend-specific container/pod APIs,
- removing the existing HTTP/WebSocket proxy surface immediately.

## Proposed phases

### Phase 1 — Optional NATS foundation
Add optional NATS config, startup wiring, and service identity.

Done when:
- current service behavior is unchanged with NATS disabled,
- NATS-enabled startup is safe and observable.

### Phase 2 — Service/runtime registration
Publish:
- service-owned runtime record,
- backend type/capabilities,
- routeability/freshness state,
- policy-aware summaries where safe.

Done when:
- callers can discover healthy `terminals` orchestrator instances and their capabilities.

### Phase 3 — Request/reply lifecycle control plane
Add request/reply handlers for:
- ensure/provision terminal for user,
- get current route target,
- touch activity / idle timestamp,
- delete/teardown terminal,
- optional policy-scoped resolution.

Done when:
- lifecycle control can be delegated over Core NATS instead of only local function calls.

### Phase 4 — JetStream lifecycle events and reconciliation
Publish durable events for:
- terminal provisioned
- terminal failed
- terminal deleted
- idle reaped
- backend reconciliation findings

Done when:
- lifecycle/audit flows are replayable and multi-instance-safe.

### Phase 5 — Edge/orchestrator split hardening
Keep HTTP/WebSocket proxy at the edge, but make it rely on registry-backed route resolution and lifecycle control.

Done when:
- proxy instances can resolve the correct backend owner using runtime freshness and explicit fallback rules.

## Acceptance criteria

1. Existing HTTP/WebSocket proxy behavior still works in local mode.
2. Multi-instance routeability no longer depends on only local in-memory state.
3. Lifecycle control can be delegated over NATS.
4. Idle reaping and reconciliation become observable/durable.
5. Raw terminal transport stays off NATS in v1.

## Recommended implementation order

1. foundation
2. registration
3. request/reply control plane
4. durable events
5. proxy hardening

## Implementation update — 2026-04-27

First-wave foundation has started:

- added optional Terminals NATS runtime settings under the existing `TERMINALS_` env prefix
- added `terminals.nats_runtime` with Open WebUI-compatible registry/routing KV publication helpers
- added lifespan wiring that publishes `terminals.{instance_id}` records when NATS is configured
- registry capabilities now report backend type, lifecycle control, route resolution, idle timeout, and service ownership
- `/health` now includes NATS registry status while keeping the existing `status: true` health contract
- added pure unit coverage for registry record shape

Still pending:

- actual Core NATS ensure/route/delete/touch handlers
- durable lifecycle/reconciliation events
- live NATS smoke with one proxy edge and one backend owner instance

## Implementation update — 2026-04-27 control-plane slice

Second-wave request/reply control-plane foundation has started:

- added optional Core NATS queue subscriptions for `ensure`, `route`, `touch`, and `delete`
- wired the control plane into FastAPI lifespan only when `TERMINALS_NATS_URL` is configured
- kept `nats-py` imports inside live NATS connection paths so local/no-NATS startup remains dependency-optional
- added JSON request/reply helpers that can be unit-tested without a live broker
- made local backend route lookup policy-aware through `get_terminal_info(user_id, policy_id="default")`
- made Kubernetes operator route lookup honor the requested policy id

Remaining risks:

- live broker request/reply smoke is still pending
- multi-instance ownership and cross-instance route selection are still future work; this slice uses a queue group to avoid duplicate lifecycle fan-out
- response payloads currently include terminal API keys because existing HTTP proxy route resolution needs them; callers must treat the NATS control plane as trusted/internal

## Ralph verification/update — 2026-04-27

Leader review confirmed the request/reply slice already uses `TERMINALS_NATS_CONTROL_QUEUE` (`terminals-control` default) queue subscriptions for lifecycle subjects.

Fresh verification:

- `python3 -m compileall terminals/config.py terminals/main.py terminals/nats_runtime.py terminals/backends/base.py terminals/backends/kubernetes_operator.py tests/test_nats_runtime.py`
- `python3 tests/test_nats_runtime.py`
- `/mnt/c/dev/NatsWebUI/open-webui-nats/.venv/Scripts/python.exe -m pytest tests/test_nats_runtime.py -q` → `7 passed`
- app import smoke via the Open WebUI venv succeeded.

Remaining blocker:

- live broker-backed ensure/route/touch/delete request/reply smoke is still pending.

## Live NATS smoke — 2026-04-27

Leader smoke used a temporary `nats:2-alpine -js` broker on `127.0.0.1:4223` and the Open WebUI Python venv with `nats-py` installed.

Evidence:

- `sync_runtime_record_to_kv(...)` wrote a `terminals.smoke-terminals` routing record.
- `NatsControlPlane` subscribed with a queue group and replied on `owui.cmd.terminals.ensure`.
- Request/reply response included the expected fake terminal route fields: `instance_id`, `instance_name`, `host`, `port`, and `api_key`.

This proves the optional NATS runtime helpers can connect to a real broker, publish registry/routing metadata, and answer Core NATS request/reply calls. Full service-level smoke with a real backend remains pending.

## Ralph architect-fix update — 2026-04-27

Architect review flagged that queue-grouping route/touch/delete can be unsafe with process-local terminal state in horizontally scaled deployments. The control-plane subscription model was tightened:

- `ensure` remains queue-grouped via `TERMINALS_NATS_CONTROL_QUEUE` to avoid duplicate provisioning.
- `route`, `touch`, and `delete` now subscribe without a queue group so the owning instance can answer from local state; callers must handle possible multiple responses/first-success semantics in the later Open WebUI caller adapter.
- Added regression coverage proving only `ensure` uses the queue group.

Additional verification:

- `python3 -m compileall terminals/nats_runtime.py tests/test_nats_runtime.py`
- `/mnt/c/dev/NatsWebUI/open-webui-nats/.venv/Scripts/python.exe -m pytest tests/test_nats_runtime.py -q` → `8 passed`
- live broker smoke confirmed both `ensure` and follow-up `route` replies with the fake backend.

Remaining design note:

- True production-grade multi-replica route selection still needs shared registry/routing integration in the Open WebUI caller adapter. This slice no longer randomly drops route requests onto one non-owning queue subscriber.

## Ralph architect-fix update 2 — 2026-04-27

Second architect review still flagged multi-replica ambiguity. Added owner-target filtering:

- `route`, `touch`, and `delete` now honor `target_instance_id` / `owner_instance_id` and return an explicit ignored response on instance mismatch.
- Added regression coverage for target-instance mismatch on route/touch/delete.
- Added live broker smoke for targeted route success and mismatched target ignored response.
- Post-fix pytest via Open WebUI venv reports `10 passed`.

Design note:

- Untargeted route requests can still fan out. The intended production caller should either target the owner from routing KV or select the first non-ignored successful response. The service now has the filtering primitive needed for safe targeted calls.
