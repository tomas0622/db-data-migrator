"""FastAPI HTTP and SSE telemetry endpoints for DB Data Migrator."""

from typing import Any, Dict, Optional
from fastapi import APIRouter, Body, HTTPException, Query, status
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict, SecretStr

from src.adapters.factory import DatabaseAdapterFactory
from src.api.sse import sse_stream_generator, telemetry_hub
from src.core.coordinator import MigrationCoordinator
from src.core.models import (
    ConnectionParams,
    DatabaseEngineType,
    MigrationConfig,
    MigrationProgressEvent,
    TableSchema,
)
from src.core.validator import SchemaValidator

# Shared coordinator instance
coordinator = MigrationCoordinator()
schema_validator = SchemaValidator()

api_router = APIRouter()


# ---------------------------------------------------------------------------
# Request Models
# ---------------------------------------------------------------------------


class TablesRequest(BaseModel):
    """Flexible request model for table listing."""
    model_config = ConfigDict(extra="ignore")

    connection: Optional[ConnectionParams] = None
    schema_name: Optional[str] = None
    # Flat ConnectionParams fields fallback
    engine_type: Optional[DatabaseEngineType] = None
    engine: Optional[str] = None
    database: Optional[str] = None
    host: Optional[str] = None
    port: Optional[int] = None
    username: Optional[str] = None
    password: Optional[SecretStr] = None


class SchemaRequest(BaseModel):
    """Flexible request model for table schema inspection."""
    model_config = ConfigDict(extra="ignore")

    connection: Optional[ConnectionParams] = None
    table_name: Optional[str] = None
    schema_name: Optional[str] = None
    # Flat ConnectionParams fields fallback
    engine_type: Optional[DatabaseEngineType] = None
    engine: Optional[str] = None
    database: Optional[str] = None
    host: Optional[str] = None
    port: Optional[int] = None
    username: Optional[str] = None
    password: Optional[SecretStr] = None


class ValidateRequest(BaseModel):
    """Request model for pre-migration schema validation."""
    model_config = ConfigDict(extra="ignore")

    source_schema: Optional[TableSchema] = None
    target_schema: Optional[TableSchema] = None
    source: Optional[TableSchema] = None
    target: Optional[TableSchema] = None
    column_mapping: Optional[Dict[str, str]] = None


class CancelRequest(BaseModel):
    """Request model for cancelling a migration job."""
    model_config = ConfigDict(extra="ignore")

    migration_id: Optional[str] = None


# ---------------------------------------------------------------------------
# Helper functions
# ---------------------------------------------------------------------------


def _extract_connection_params(data: Any) -> ConnectionParams:
    """Extract or construct ConnectionParams from nested or flat dict/model."""
    if isinstance(data, ConnectionParams):
        return data
    if hasattr(data, "connection") and data.connection is not None:
        return data.connection
    if isinstance(data, dict) and "connection" in data and data["connection"]:
        return ConnectionParams.model_validate(data["connection"])

    raw_dict = data.model_dump() if hasattr(data, "model_dump") else dict(data)
    # Remove non-connection keys
    clean_dict = {
        k: v
        for k, v in raw_dict.items()
        if k not in ("table_name", "schema_name", "connection")
        and v is not None
    }
    return ConnectionParams.model_validate(clean_dict)


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------


@api_router.post("/api/connect")
@api_router.post("/api/test-connection")
def connect_endpoint(params: ConnectionParams) -> Dict[str, Any]:
    """Test database connectivity and measure round-trip latency in ms.

    Credentials are kept strictly in transient memory and never persisted.
    """
    try:
        adapter = DatabaseAdapterFactory.create(params)
    except Exception as exc:
        return {
            "success": False,
            "latency_ms": 0.0,
            "message": f"Connection configuration error: {exc}",
        }

    try:
        result = adapter.test_connection()
        return result
    except Exception as exc:
        return {
            "success": False,
            "latency_ms": 0.0,
            "message": f"Connection failed: {exc}",
        }
    finally:
        adapter.close()


@api_router.post("/api/tables")
def tables_endpoint(req: TablesRequest) -> Dict[str, Any]:
    """Return list of tables in the specified or default database schema."""
    try:
        conn = _extract_connection_params(req)
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"Invalid connection parameters: {exc}",
        )

    try:
        adapter = DatabaseAdapterFactory.create(conn)
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Failed to initialize database adapter: {exc}",
        )

    try:
        schema_name = req.schema_name or conn.schema_name
        tables = adapter.get_tables(schema_name=schema_name)
        return {"tables": tables}
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to inspect tables: {exc}",
        )
    finally:
        adapter.close()


@api_router.post("/api/schema")
@api_router.post("/api/inspect-schema")
def schema_endpoint(
    req: SchemaRequest,
    table_name: Optional[str] = Query(None),
) -> Dict[str, Any]:
    """Inspect and return structural schema for a specified database table."""
    effective_table = table_name or req.table_name
    if not effective_table:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="table_name is required in payload or query parameter.",
        )

    try:
        conn = _extract_connection_params(req)
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"Invalid connection parameters: {exc}",
        )

    try:
        adapter = DatabaseAdapterFactory.create(conn)
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Failed to initialize database adapter: {exc}",
        )

    try:
        schema_name = req.schema_name or conn.schema_name
        schema = adapter.get_table_schema(
            table_name=effective_table,
            schema_name=schema_name,
        )
        return {"schema": schema}
    except Exception:
        # Gracefully handle nonexistent tables
        return {
            "schema": TableSchema(
                table_name=effective_table,
                schema_name=schema_name,
                columns=[],
                primary_keys=[],
            )
        }
    finally:
        adapter.close()


@api_router.post("/api/validate")
def validate_endpoint(req: ValidateRequest) -> Dict[str, Any]:
    """Compare source and target schemas and return validation diff report."""
    src = req.source_schema or req.source
    tgt = req.target_schema or req.target

    if src is None or tgt is None:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Both source and target schemas are required.",
        )

    mapping = req.column_mapping or {}
    report = schema_validator.validate(src, tgt, column_mapping=mapping)
    return {"report": report}


@api_router.post("/api/migrate", status_code=status.HTTP_202_ACCEPTED)
@api_router.post("/api/start", status_code=status.HTTP_202_ACCEPTED)
def migrate_endpoint(config: MigrationConfig) -> Dict[str, Any]:
    """Start asynchronous chunked migration job in background thread."""
    migration_id = coordinator.start_migration(
        config=config,
        observer=telemetry_hub,
    )
    return {"migration_id": migration_id}


@api_router.post("/api/cancel")
@api_router.post("/api/cancel/{migration_id}")
def cancel_endpoint(
    migration_id: Optional[str] = None,
    body: Optional[CancelRequest] = Body(None),
    query_id: Optional[str] = Query(None, alias="migration_id"),
) -> Any:
    """Signal cooperative cancellation for active migration job."""
    body_id = body.migration_id if body else None
    target_id = migration_id or body_id or query_id
    if not target_id:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="migration_id is required.",
        )

    success = coordinator.cancel_migration(target_id)
    if not success:
        return JSONResponse(
            status_code=status.HTTP_404_NOT_FOUND,
            content={
                "success": False,
                "cancelled": False,
                "status": "NOT_FOUND",
                "message": (
                    f"Migration {target_id} not found or already finished."
                ),
            },
        )

    return {
        "success": True,
        "cancelled": True,
        "status": "CANCELLED",
        "migration_id": target_id,
    }


@api_router.get("/api/status/{migration_id}")
@api_router.get("/api/migrate/{migration_id}")
@api_router.get("/api/migration/{migration_id}")
def status_endpoint(migration_id: str) -> MigrationProgressEvent:
    """Return latest real-time progress telemetry event for a migration job."""
    status_event = coordinator.get_status(migration_id)
    if status_event is None:
        status_event = telemetry_hub.get_latest_event(migration_id)

    if status_event is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Migration {migration_id} not found.",
        )

    return status_event


@api_router.get("/api/stream/{migration_id}")
def stream_endpoint(migration_id: str) -> StreamingResponse:
    """Server-Sent Events endpoint streaming real-time migration progress."""
    return StreamingResponse(
        sse_stream_generator(telemetry_hub, migration_id=migration_id),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@api_router.get("/api/telemetry/sse")
@api_router.get("/api/sse")
def telemetry_sse_endpoint() -> StreamingResponse:
    """Server-Sent Events endpoint streaming global migration telemetry."""
    return StreamingResponse(
        sse_stream_generator(telemetry_hub, migration_id=None),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


# ---------------------------------------------------------------------------
# FastAPI app factory and direct instance
# ---------------------------------------------------------------------------


def create_app() -> Any:
    """Create and configure FastAPI application instance with routes."""
    from fastapi import FastAPI
    from fastapi.middleware.cors import CORSMiddleware

    app_instance = FastAPI(
        title="DB Data Migrator",
        description=(
            "High-performance, memory-bounded database data migration tool."
        ),
        version="1.0.0",
    )

    app_instance.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    app_instance.include_router(api_router)
    return app_instance


app = create_app()
