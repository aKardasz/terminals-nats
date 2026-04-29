"""FastAPI application assembly."""

from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from terminals.backends import create_backend
from terminals.config import settings
from terminals.db.session import close_db, init_db
from terminals.logging import setup_logging
from terminals.middleware import RequestIdMiddleware
from terminals.nats_runtime import (
    NatsControlPlane,
    NatsRuntimeConfig,
    NatsRuntimeRegistry,
    build_terminals_service_record,
)
from terminals.routers.auth import close_auth_client
from terminals.routers.proxy import close_proxy_client, router as proxy_router


def _build_nats_runtime_record():
    return build_terminals_service_record(
        instance_id=settings.nats_instance_id,
        backend=settings.backend,
        idle_timeout_minutes=settings.idle_timeout_minutes,
        freshness_seconds=settings.runtime_registry_freshness_seconds,
        heartbeat_interval_seconds=settings.runtime_registry_heartbeat_interval_seconds,
    )


async def start_nats_runtime_registry(app: FastAPI):
    if not settings.nats_url:
        return None
    runtime = NatsRuntimeRegistry(
        NatsRuntimeConfig(
            nats_url=settings.nats_url,
            instance_id=settings.nats_instance_id,
            nats_name=settings.nats_name,
            connect_timeout=settings.nats_connect_timeout,
            heartbeat_interval_seconds=settings.runtime_registry_heartbeat_interval_seconds,
            control_queue=settings.nats_control_queue,
        ),
        _build_nats_runtime_record,
    )
    app.state.nats_runtime_registry = runtime
    await runtime.start()
    return runtime


async def start_nats_control_plane(app: FastAPI):
    if not settings.nats_url:
        return None
    control_plane = NatsControlPlane(
        NatsRuntimeConfig(
            nats_url=settings.nats_url,
            instance_id=settings.nats_instance_id,
            nats_name=settings.nats_name,
            connect_timeout=settings.nats_connect_timeout,
            heartbeat_interval_seconds=settings.runtime_registry_heartbeat_interval_seconds,
            control_queue=settings.nats_control_queue,
        ),
        app.state.backend,
    )
    app.state.nats_control_plane = control_plane
    await control_plane.start()
    return control_plane


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Startup / shutdown lifecycle."""
    # Run DB migrations first (alembic's fileConfig reconfigures logging).
    init_db()

    # Set up loguru AFTER alembic so our InterceptHandler isn't overwritten.
    setup_logging()

    app.state.backend = create_backend()

    # Recover state from any running containers (survives process restart).
    if hasattr(app.state.backend, "reconcile"):
        await app.state.backend.reconcile()

    app.state.backend.start_reaper()
    await start_nats_runtime_registry(app)
    await start_nats_control_plane(app)

    yield

    control_plane = getattr(app.state, "nats_control_plane", None)
    if control_plane is not None:
        await control_plane.close()
    runtime = getattr(app.state, "nats_runtime_registry", None)
    if runtime is not None:
        await runtime.close()
    await app.state.backend.stop_reaper()
    await close_proxy_client()
    await close_auth_client()
    await app.state.backend.close()
    await close_db()


app = FastAPI(
    title="Terminals",
    description="Multi-tenant terminal orchestrator for Open Terminal.",
    version="0.1.0",
    lifespan=lifespan,
    openapi_url=None,  # Disable built-in OpenAPI; proxy router serves the terminal spec
)

app.add_middleware(RequestIdMiddleware)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.get("/health")
async def health():
    runtime = getattr(app.state, "nats_runtime_registry", None)
    control_plane = getattr(app.state, "nats_control_plane", None)
    return {
        "status": True,
        "nats": {
            "enabled": bool(settings.nats_url),
            "registry_started": bool(runtime and runtime.started),
            "control_plane_started": bool(control_plane and control_plane.started),
            "last_error": getattr(runtime, "last_error", None),
            "control_plane_last_error": getattr(control_plane, "last_error", None),
        },
    }


from terminals.routers.policy import router as policy_router

# Policy CRUD must be before the catch-all proxy.
app.include_router(policy_router)

# Catch-all proxy router must be last so /health and /api are matched first.
app.include_router(proxy_router)
