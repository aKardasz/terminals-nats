import asyncio
import inspect
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from terminals.nats_runtime import (
    TERMINALS_DELETE_SUBJECT,
    TERMINALS_ENSURE_SUBJECT,
    TERMINALS_ROUTE_SUBJECT,
    TERMINALS_TOUCH_SUBJECT,
    NatsControlPlane,
    NatsRuntimeConfig,
    build_terminals_service_record,
)


def test_build_terminals_service_record_reports_backend_and_subjects():
    record = build_terminals_service_record(
        instance_id="instance-1",
        backend="docker",
        idle_timeout_minutes=15,
        version_value="test",
    )

    assert record["service_id"] == "terminals.instance-1"
    assert record["service_type"] == "terminals"
    assert TERMINALS_ENSURE_SUBJECT in record["subjects"]
    assert record["capabilities"]["backend"] == "docker"
    assert record["capabilities"]["service_owner"] == "terminals"
    assert record["routing"]["workspace_scope"] == "multi-tenant"
    assert record["expires_at"] > record["observed_at"]


def test_build_terminals_service_record_reports_control_plane_subjects():
    record = build_terminals_service_record(
        instance_id="instance-1",
        backend="docker",
        idle_timeout_minutes=15,
        version_value="test",
    )

    assert TERMINALS_ENSURE_SUBJECT in record["subjects"]
    assert TERMINALS_ROUTE_SUBJECT in record["subjects"]
    assert TERMINALS_TOUCH_SUBJECT in record["subjects"]
    assert TERMINALS_DELETE_SUBJECT in record["subjects"]
    assert record["capabilities"]["lifecycle_control"] is True
    assert record["capabilities"]["route_resolution"] is True


def test_nats_control_plane_ensure_replies_with_terminal():
    backend = FakeBackend()
    control = make_control_plane(backend)
    msg = FakeMsg({"user_id": "alice", "policy_id": "python", "spec": {"image": "py"}})

    run(control._handle_ensure(msg))

    assert backend.ensure_calls == [("alice", "python", {"image": "py"})]
    assert msg.responses == [
        {
            "ok": True,
            "operation": "ensure",
            "terminal": {
                "instance_id": "terminal-alice-python",
                "instance_name": "terminal-alice-python",
                "host": "127.0.0.1",
                "port": 3000,
                "api_key": "secret-alice-python",
            },
        }
    ]


def test_nats_control_plane_route_lookup_does_not_provision():
    backend = FakeBackend()
    run(backend.ensure_terminal("alice", policy_id="python", spec=None))
    backend.ensure_calls.clear()
    control = make_control_plane(backend)
    msg = FakeMsg({"user_id": "alice", "policy_id": "python"})

    run(control._handle_route(msg))

    assert backend.ensure_calls == []
    assert msg.responses[0]["ok"] is True
    assert msg.responses[0]["operation"] == "route"
    assert msg.responses[0]["found"] is True
    assert msg.responses[0]["status"] == "running"
    assert msg.responses[0]["terminal"]["instance_id"] == "terminal-alice-python"


def test_nats_control_plane_route_lookup_reports_missing():
    backend = FakeBackend()
    control = make_control_plane(backend)
    msg = FakeMsg({"user_id": "missing"})

    run(control._handle_route(msg))

    assert msg.responses == [
        {
            "ok": True,
            "operation": "route",
            "found": False,
            "terminal": None,
        }
    ]


def test_nats_control_plane_touch_and_delete_use_backend_methods():
    backend = FakeBackend()
    run(backend.ensure_terminal("alice", policy_id="python", spec=None))
    control = make_control_plane(backend)
    touch_msg = FakeMsg({"user_id": "alice", "policy_id": "python"})
    delete_msg = FakeMsg({"user_id": "alice", "policy_id": "python"})

    run(control._handle_touch(touch_msg))
    run(control._handle_delete(delete_msg))

    assert backend.touch_calls == [("alice", "python")]
    assert touch_msg.responses == [{"ok": True, "operation": "touch", "touched": True}]
    assert backend.teardown_calls == ["terminal-alice-python"]
    assert delete_msg.responses == [
        {
            "ok": True,
            "operation": "delete",
            "deleted": True,
            "instance_id": "terminal-alice-python",
        }
    ]
    assert run(backend.get_terminal_info("alice", policy_id="python")) is None


def test_nats_control_plane_rejects_bad_json():
    backend = FakeBackend()
    control = make_control_plane(backend)
    msg = FakeMsg.raw(b"{not-json")

    run(control._handle_ensure(msg))

    assert msg.responses == [
        {
            "ok": False,
            "error": {
                "code": "bad_request",
                "message": "request payload must be valid JSON",
            },
        }
    ]


def test_nats_control_plane_route_ignores_target_instance_mismatch():
    backend = FakeBackend()
    run(backend.ensure_terminal("alice", policy_id="python", spec=None))
    backend.ensure_calls.clear()
    control = make_control_plane(backend)
    msg = FakeMsg({"user_id": "alice", "policy_id": "python", "target_instance_id": "other-instance"})

    run(control._handle_route(msg))

    assert msg.responses == [
        {
            "ok": True,
            "operation": "route",
            "found": False,
            "terminal": None,
            "ignored": True,
            "reason": "target_instance_mismatch",
        }
    ]


def test_nats_control_plane_touch_delete_ignore_target_instance_mismatch():
    backend = FakeBackend()
    run(backend.ensure_terminal("alice", policy_id="python", spec=None))
    control = make_control_plane(backend)
    touch_msg = FakeMsg({"user_id": "alice", "policy_id": "python", "target_instance_id": "other-instance"})
    delete_msg = FakeMsg({"user_id": "alice", "policy_id": "python", "target_instance_id": "other-instance"})

    run(control._handle_touch(touch_msg))
    run(control._handle_delete(delete_msg))

    assert touch_msg.responses == [{"ok": True, "operation": "touch", "touched": False, "ignored": True, "reason": "target_instance_mismatch"}]
    assert delete_msg.responses == [{"ok": True, "operation": "delete", "deleted": False, "ignored": True, "reason": "target_instance_mismatch"}]
    assert backend.touch_calls == []
    assert backend.teardown_calls == []


def test_nats_control_plane_start_queue_groups_only_ensure():
    class FakeConnection:
        def __init__(self):
            self.subscriptions = []
            self.drained = False

        async def subscribe(self, subject, queue=None, cb=None):
            self.subscriptions.append((subject, queue, cb))
            return FakeSubscription()

        async def drain(self):
            self.drained = True

    class FakeSubscription:
        async def unsubscribe(self):
            return None

    async def run_case():
        fake = FakeConnection()

        async def connect(*args, **kwargs):
            return fake

        import terminals.nats_runtime as nr
        original = nr._connect_nats
        nr._connect_nats = connect
        try:
            control = NatsControlPlane(
                NatsRuntimeConfig(nats_url="nats://example:4222", instance_id="test", control_queue="terminals-control"),
                FakeBackend(),
            )
            await control.start()
            queues = {subject: queue for subject, queue, _ in fake.subscriptions}
            assert queues[TERMINALS_ENSURE_SUBJECT] == "terminals-control"
            assert queues[TERMINALS_ROUTE_SUBJECT] is None
            assert queues[TERMINALS_TOUCH_SUBJECT] is None
            assert queues[TERMINALS_DELETE_SUBJECT] is None
            await control.close()
            assert fake.drained is True
        finally:
            nr._connect_nats = original

    run(run_case())


def make_control_plane(backend):
    return NatsControlPlane(
        NatsRuntimeConfig(nats_url="", instance_id="test-instance"),
        backend,
    )


def run(awaitable):
    return asyncio.run(awaitable)


class FakeMsg:
    def __init__(self, payload):
        self.data = json.dumps(payload).encode("utf-8")
        self.responses = []

    @classmethod
    def raw(cls, data):
        msg = cls({})
        msg.data = data
        return msg

    async def respond(self, data):
        self.responses.append(json.loads(data.decode("utf-8")))


class FakeBackend:
    def __init__(self):
        self._instances = {}
        self._activity = {}
        self._specs = {}
        self._locks = {}
        self.ensure_calls = []
        self.touch_calls = []
        self.teardown_calls = []

    @staticmethod
    def _key(user_id, policy_id="default"):
        return f"{user_id}:{policy_id}"

    async def ensure_terminal(self, user_id, policy_id="default", spec=None):
        self.ensure_calls.append((user_id, policy_id, spec))
        key = self._key(user_id, policy_id)
        terminal = {
            "instance_id": f"terminal-{user_id}-{policy_id}",
            "instance_name": f"terminal-{user_id}-{policy_id}",
            "host": "127.0.0.1",
            "port": 3000,
            "api_key": f"secret-{user_id}-{policy_id}",
        }
        self._instances[key] = terminal
        return terminal

    async def get_terminal_info(self, user_id, policy_id="default"):
        return self._instances.get(self._key(user_id, policy_id))

    async def touch_activity(self, user_id, policy_id="default"):
        self.touch_calls.append((user_id, policy_id))

    async def status(self, instance_id):
        if instance_id in {terminal["instance_id"] for terminal in self._instances.values()}:
            return "running"
        return "missing"

    async def teardown(self, instance_id):
        self.teardown_calls.append(instance_id)


def run_all_tests():
    for name, test in sorted(globals().items()):
        if not name.startswith("test_") or not callable(test):
            continue
        if inspect.iscoroutinefunction(test):
            asyncio.run(test())
        else:
            test()


if __name__ == "__main__":
    run_all_tests()
