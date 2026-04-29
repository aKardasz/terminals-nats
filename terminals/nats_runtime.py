"""Optional NATS runtime registration for the Terminals orchestrator."""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import logging
from dataclasses import dataclass
from typing import Any

log = logging.getLogger(__name__)

REGISTRY_BUCKET = "owui_registry"
ROUTING_BUCKET = "owui_routing"
INSTANCE_REGISTRY_KEY_PREFIX = "service"
DEFAULT_FRESHNESS_SECONDS = 90
DEFAULT_HEARTBEAT_INTERVAL_SECONDS = 30

TERMINALS_ENSURE_SUBJECT = "owui.cmd.terminals.ensure"
TERMINALS_ROUTE_SUBJECT = "owui.cmd.terminals.route"
TERMINALS_DELETE_SUBJECT = "owui.cmd.terminals.delete"
TERMINALS_TOUCH_SUBJECT = "owui.cmd.terminals.touch"


def build_terminals_service_record(
    *,
    instance_id: str,
    version_value: str = "0.1.0",
    backend: str,
    idle_timeout_minutes: int,
    status: str = "healthy",
    freshness_seconds: int = DEFAULT_FRESHNESS_SECONDS,
    heartbeat_interval_seconds: int = DEFAULT_HEARTBEAT_INTERVAL_SECONDS,
) -> dict[str, Any]:
    observed_at = _utc_now()
    return {
        "service_id": f"terminals.{instance_id}",
        "service_type": "terminals",
        "instance_id": instance_id,
        "registration_scope": "instance",
        "version": version_value,
        "status": status,
        "subjects": [
            TERMINALS_ENSURE_SUBJECT,
            TERMINALS_ROUTE_SUBJECT,
            TERMINALS_DELETE_SUBJECT,
            TERMINALS_TOUCH_SUBJECT,
        ],
        "capabilities": {
            "backend": backend,
            "lifecycle_control": True,
            "route_resolution": True,
            "idle_timeout_minutes": idle_timeout_minutes,
            "service_owner": "terminals",
            "nats_foundation": True,
        },
        "routing": {
            "owner": "terminals",
            "region": "local",
            "workspace_scope": "multi-tenant",
        },
        "observed_at": observed_at,
        "expires_at": _compute_expires_at(observed_at, freshness_seconds),
        "heartbeat_interval_seconds": heartbeat_interval_seconds,
    }


@dataclass
class NatsRuntimeConfig:
    nats_url: str
    instance_id: str
    nats_name: str = "terminals"
    connect_timeout: float = 2.0
    heartbeat_interval_seconds: int = DEFAULT_HEARTBEAT_INTERVAL_SECONDS
    control_queue: str = "terminals-control"


class NatsRuntimeRegistry:
    def __init__(self, config: NatsRuntimeConfig, record_factory):
        self.config = config
        self.record_factory = record_factory
        self._task: asyncio.Task | None = None
        self.started = False
        self.last_error: str | None = None

    async def start(self) -> None:
        if not self.config.nats_url:
            return
        self.started = True
        await self.sync_once()
        self._task = asyncio.create_task(self._heartbeat_loop())

    async def close(self) -> None:
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        self.started = False

    async def sync_once(self) -> None:
        try:
            await sync_runtime_record_to_kv(
                self.config.nats_url,
                self.record_factory(),
                nats_name=self.config.nats_name,
                instance_id=self.config.instance_id,
                connect_timeout=self.config.connect_timeout,
            )
            self.last_error = None
        except ImportError:
            self.last_error = "nats-py is not installed"
            log.warning("Terminals NATS registry sync skipped because nats-py is not installed.")
        except Exception as exc:  # pragma: no cover - live NATS failure path
            self.last_error = str(exc)
            log.exception("Terminals NATS registry sync failed.")

    async def _heartbeat_loop(self) -> None:
        while True:
            await asyncio.sleep(self.config.heartbeat_interval_seconds)
            await self.sync_once()


class NatsControlPlane:
    """Core NATS request/reply lifecycle handlers for terminal orchestration.

    The class is intentionally independent from FastAPI so request handlers can
    be exercised as plain async Python functions without a live NATS server.
    """

    def __init__(self, config: NatsRuntimeConfig, backend) -> None:
        self.config = config
        self.backend = backend
        self._nc = None
        self._subscriptions: list[Any] = []
        self.started = False
        self.last_error: str | None = None

    async def start(self) -> None:
        if not self.config.nats_url:
            return
        try:
            self._nc = await _connect_nats(
                self.config.nats_url,
                nats_name=self.config.nats_name,
                instance_id=self.config.instance_id,
                connect_timeout=self.config.connect_timeout,
                connection_role="control",
            )
            for subject, handler, queue in (
                (TERMINALS_ENSURE_SUBJECT, self._handle_ensure, self.config.control_queue),
                (TERMINALS_ROUTE_SUBJECT, self._handle_route, None),
                (TERMINALS_TOUCH_SUBJECT, self._handle_touch, None),
                (TERMINALS_DELETE_SUBJECT, self._handle_delete, None),
            ):
                sub = await self._nc.subscribe(
                    subject,
                    queue=queue,
                    cb=handler,
                )
                self._subscriptions.append(sub)
            self.started = True
            self.last_error = None
        except ImportError:
            self.last_error = "nats-py is not installed"
            log.warning("Terminals NATS control plane skipped because nats-py is not installed.")
        except Exception as exc:  # pragma: no cover - live NATS failure path
            self.last_error = str(exc)
            log.exception("Terminals NATS control plane startup failed.")

    async def close(self) -> None:
        for sub in self._subscriptions:
            try:
                await sub.unsubscribe()
            except Exception:  # pragma: no cover - defensive live NATS cleanup
                log.debug("Failed to unsubscribe NATS control-plane subscription", exc_info=True)
        self._subscriptions.clear()
        if self._nc is not None:
            await self._nc.drain()
            self._nc = None
        self.started = False

    async def _handle_ensure(self, msg) -> None:
        payload = _decode_request(msg)
        if not payload["ok"]:
            await _respond(msg, payload)
            return

        request = payload["request"]
        user_id = _required_string(request, "user_id")
        if user_id is None:
            await _respond_error(msg, "bad_request", "user_id is required")
            return

        policy_id = _optional_string(request, "policy_id", default="default")
        spec = request.get("spec")
        if spec is not None and not isinstance(spec, dict):
            await _respond_error(msg, "bad_request", "spec must be an object when provided")
            return

        try:
            terminal = await self.backend.ensure_terminal(user_id, policy_id=policy_id, spec=spec)
            if terminal is None:
                await _respond_error(msg, "provision_failed", "backend returned no terminal")
                return
            await _respond_ok(msg, "ensure", terminal=_terminal_response(terminal))
        except Exception as exc:
            log.exception("NATS ensure handler failed")
            await _respond_exception(msg, exc)

    async def _handle_route(self, msg) -> None:
        payload = _decode_request(msg)
        if not payload["ok"]:
            await _respond(msg, payload)
            return

        request = payload["request"]
        user_id = _required_string(request, "user_id")
        if user_id is None:
            await _respond_error(msg, "bad_request", "user_id is required")
            return

        policy_id = _optional_string(request, "policy_id", default="default")
        if not _request_targets_this_instance(request, self.config.instance_id):
            await _respond_ok(msg, "route", found=False, terminal=None, ignored=True, reason="target_instance_mismatch")
            return
        try:
            terminal = await _get_terminal_info(self.backend, user_id, policy_id)
            if terminal is None:
                await _respond_ok(msg, "route", found=False, terminal=None)
                return
            status = await self.backend.status(terminal["instance_id"])
            if status != "running":
                await _respond_ok(
                    msg,
                    "route",
                    found=False,
                    terminal=None,
                    status=status,
                )
                return
            await _respond_ok(
                msg,
                "route",
                found=True,
                terminal=_terminal_response(terminal),
                status=status,
            )
        except Exception as exc:
            log.exception("NATS route handler failed")
            await _respond_exception(msg, exc)

    async def _handle_touch(self, msg) -> None:
        payload = _decode_request(msg)
        if not payload["ok"]:
            await _respond(msg, payload)
            return

        request = payload["request"]
        user_id = _required_string(request, "user_id")
        if user_id is None:
            await _respond_error(msg, "bad_request", "user_id is required")
            return

        policy_id = _optional_string(request, "policy_id", default="default")
        if not _request_targets_this_instance(request, self.config.instance_id):
            await _respond_ok(msg, "touch", touched=False, ignored=True, reason="target_instance_mismatch")
            return
        try:
            await self.backend.touch_activity(user_id, policy_id=policy_id)
            await _respond_ok(msg, "touch", touched=True)
        except Exception as exc:
            log.exception("NATS touch handler failed")
            await _respond_exception(msg, exc)

    async def _handle_delete(self, msg) -> None:
        payload = _decode_request(msg)
        if not payload["ok"]:
            await _respond(msg, payload)
            return

        request = payload["request"]
        user_id = _optional_string(request, "user_id", default="")
        policy_id = _optional_string(request, "policy_id", default="default")
        instance_id = _optional_string(request, "instance_id", default="")
        if not _request_targets_this_instance(request, self.config.instance_id):
            await _respond_ok(msg, "delete", deleted=False, ignored=True, reason="target_instance_mismatch")
            return

        try:
            if not instance_id:
                if not user_id:
                    await _respond_error(msg, "bad_request", "user_id or instance_id is required")
                    return
                terminal = await _get_terminal_info(self.backend, user_id, policy_id)
                if terminal is None:
                    await _respond_ok(msg, "delete", deleted=False, status="missing")
                    return
                instance_id = terminal["instance_id"]

            await self.backend.teardown(instance_id)
            if user_id:
                _forget_tracked_terminal(self.backend, user_id, policy_id)
            await _respond_ok(msg, "delete", deleted=True, instance_id=instance_id)
        except Exception as exc:
            log.exception("NATS delete handler failed")
            await _respond_exception(msg, exc)


async def sync_runtime_record_to_kv(
    nats_url: str,
    record: dict[str, Any],
    *,
    nats_name: str,
    instance_id: str,
    connect_timeout: float,
) -> None:
    nc = await _connect_nats(nats_url, nats_name=nats_name, instance_id=instance_id, connect_timeout=connect_timeout)
    try:
        js = nc.jetstream()
        registry_kv = await _get_or_create_key_value(js, REGISTRY_BUCKET)
        routing_kv = await _get_or_create_key_value(js, ROUTING_BUCKET)
        await registry_kv.put(_runtime_service_instance_key(record), json.dumps(record).encode("utf-8"))
        await routing_kv.put(record["service_id"], json.dumps(_route_snapshot(record)).encode("utf-8"))
    finally:
        await nc.drain()


async def _connect_nats(
    nats_url: str,
    *,
    nats_name: str,
    instance_id: str,
    connect_timeout: float,
    connection_role: str = "registry",
):
    import nats

    servers = [server.strip() for server in nats_url.split(",") if server.strip()]
    return await nats.connect(
        servers=servers,
        name=f"{nats_name}-{connection_role}-{instance_id}",
        connect_timeout=connect_timeout,
    )


async def _get_or_create_key_value(js, bucket: str):
    from nats.js import api
    from nats.js.errors import BucketNotFoundError

    try:
        return await js.key_value(bucket)
    except BucketNotFoundError:
        return await js.create_key_value(config=api.KeyValueConfig(bucket=bucket))


def _runtime_service_instance_key(record: dict[str, Any]) -> str:
    return f"{INSTANCE_REGISTRY_KEY_PREFIX}/{record['service_type']}/{record['service_id']}/{record['instance_id']}"


def _route_snapshot(record: dict[str, Any]) -> dict[str, Any]:
    return {
        "service_id": record["service_id"],
        "service_type": record["service_type"],
        "instance_id": record["instance_id"],
        "status": record["status"],
        "observed_at": record["observed_at"],
        "expires_at": record.get("expires_at"),
        "heartbeat_interval_seconds": record.get("heartbeat_interval_seconds"),
        "route_eligible": record["status"] == "healthy",
        "registration_scope": "derived",
    }


async def _get_terminal_info(backend, user_id: str, policy_id: str) -> dict[str, Any] | None:
    try:
        return await backend.get_terminal_info(user_id, policy_id=policy_id)
    except TypeError:
        # Older/specialized backends may only support user-scoped lookup.
        return await backend.get_terminal_info(user_id)


def _forget_tracked_terminal(backend, user_id: str, policy_id: str) -> None:
    key_factory = getattr(backend, "_key", None)
    key = key_factory(user_id, policy_id) if key_factory is not None else f"{user_id}:{policy_id}"
    for attr in ("_instances", "_specs", "_activity", "_locks"):
        mapping = getattr(backend, attr, None)
        if isinstance(mapping, dict):
            mapping.pop(key, None)


def _decode_request(msg) -> dict[str, Any]:
    try:
        raw = msg.data.decode("utf-8") if isinstance(msg.data, bytes) else str(msg.data)
        request = json.loads(raw or "{}")
    except (UnicodeDecodeError, json.JSONDecodeError):
        return _error_response("bad_request", "request payload must be valid JSON")
    if not isinstance(request, dict):
        return _error_response("bad_request", "request payload must be a JSON object")
    return {"ok": True, "request": request}


def _request_targets_this_instance(request: dict[str, Any], instance_id: str) -> bool:
    target = request.get("target_instance_id") or request.get("owner_instance_id")
    return not target or str(target) == instance_id


def _required_string(request: dict[str, Any], key: str) -> str | None:
    value = request.get(key)
    if isinstance(value, str) and value:
        return value
    return None


def _optional_string(request: dict[str, Any], key: str, *, default: str) -> str:
    value = request.get(key, default)
    return value if isinstance(value, str) and value else default


def _terminal_response(terminal: dict[str, Any]) -> dict[str, Any]:
    return {
        "instance_id": terminal.get("instance_id"),
        "instance_name": terminal.get("instance_name"),
        "host": terminal.get("host"),
        "port": terminal.get("port"),
        "api_key": terminal.get("api_key"),
    }


async def _respond_ok(msg, operation: str, **fields: Any) -> None:
    await _respond(msg, {"ok": True, "operation": operation, **fields})


async def _respond_error(msg, code: str, message: str) -> None:
    await _respond(msg, _error_response(code, message))


async def _respond_exception(msg, exc: Exception) -> None:
    await _respond_error(msg, "backend_error", str(exc))


async def _respond(msg, response: dict[str, Any]) -> None:
    await msg.respond(json.dumps(response, sort_keys=True).encode("utf-8"))


def _error_response(code: str, message: str) -> dict[str, Any]:
    return {"ok": False, "error": {"code": code, "message": message}}


def _compute_expires_at(observed_at: str, freshness_seconds: int) -> str:
    observed = dt.datetime.fromisoformat(observed_at.replace("Z", "+00:00"))
    return (observed + dt.timedelta(seconds=freshness_seconds)).isoformat(timespec="seconds").replace("+00:00", "Z")


def _utc_now() -> str:
    return dt.datetime.now(dt.UTC).isoformat(timespec="seconds").replace("+00:00", "Z")
