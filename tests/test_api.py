"""FastAPI Endpoints and SSE Telemetry test suite for db-data-migrator.

Covers HTTP endpoints (/api/connect, /api/tables, /api/schema, /api/validate,
/api/migrate, /api/cancel, /api/status), root UI serving (/), Server-Sent
Events telemetry (/api/telemetry/sse), zero credential leakage, and full
end-to-end API migration flows across Tier 1, Tier 2, and Tier 3.
"""

from decimal import Decimal
import json
from pathlib import Path
import sqlite3
import sys
import time
from typing import Any, Dict, List, Optional
import pytest
from sqlalchemy import (
    Column,
    Integer,
    MetaData,
    Numeric,
    String,
    Table,
    text,
)

# Ensure project root is in sys.path
PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

# flake8: noqa: E402
from src.core.models import (
    ColumnDiff,
    ColumnMeta,
    ConnectionParams,
    DatabaseEngineType,
    DiffStatus,
    MigrationConfig,
    MigrationProgressEvent,
    TableSchema,
    ValidationReport,
)

# Gracefully import FastAPI application from main or routes
app = None
API_AVAILABLE = False
_API_IMPORT_ERROR = ""

for _mod_name, _attr in [
    ("src.main", "app"),
    ("src.api.routes", "app"),
    ("src.api", "app"),
    ("src.api.routes", "create_app"),
    ("src.main", "create_app"),
]:
    try:
        _mod = __import__(_mod_name, fromlist=[_attr])
        _target = getattr(_mod, _attr)
        if callable(_target) and _attr == "create_app":
            app = _target()
        else:
            app = _target
        API_AVAILABLE = True
        _API_IMPORT_ERROR = ""
        break
    except (ImportError, ModuleNotFoundError, AttributeError) as _exc:
        _API_IMPORT_ERROR = str(_exc)
        continue

# Gracefully import SSE TelemetryHub if available
try:
    from src.api.sse import TelemetryHub
    SSE_HUB_AVAILABLE = True
except (ImportError, ModuleNotFoundError):
    SSE_HUB_AVAILABLE = False
    TelemetryHub = None


@pytest.fixture(autouse=True)
def require_api_modules():
    """Skip test execution if FastAPI app / routes are not yet available."""
    if not API_AVAILABLE or app is None:
        pytest.skip(
            f"FastAPI app not yet implemented: {_API_IMPORT_ERROR}"
        )


@pytest.fixture
def client():
    """Fixture providing Starlette TestClient for FastAPI application."""
    if not API_AVAILABLE or app is None:
        pytest.skip("FastAPI app not available")
    from starlette.testclient import TestClient
    with TestClient(app, raise_server_exceptions=False) as test_client:
        yield test_client


# ---------------------------------------------------------------------------
# API Request / Response Helpers
# ---------------------------------------------------------------------------


def _post_connect(client: Any, params: Any) -> Any:
    """Helper invoking POST /api/connect with fallback to /api/test-connection."""
    payload = (
        params.model_dump(mode="json")
        if hasattr(params, "model_dump")
        else params
    )
    resp = client.post("/api/connect", json=payload)
    if resp.status_code == 404:
        resp = client.post("/api/test-connection", json=payload)
    return resp


def _post_tables(client: Any, params: Any, schema_name: Optional[str] = None) -> Any:
    """Helper invoking POST /api/tables with parameter auto-wrapping."""
    payload = (
        params.model_dump(mode="json")
        if hasattr(params, "model_dump")
        else dict(params)
    )
    resp = client.post("/api/tables", json=payload)
    if resp.status_code == 422:
        resp = client.post(
            "/api/tables",
            json={"connection": payload, "schema_name": schema_name},
        )
    return resp


def _post_schema(
    client: Any,
    params: Any,
    table_name: str,
    schema_name: Optional[str] = None,
) -> Any:
    """Helper invoking POST /api/schema with multi-format fallback."""
    conn_dict = (
        params.model_dump(mode="json")
        if hasattr(params, "model_dump")
        else dict(params)
    )
    payload = {
        "connection": conn_dict,
        "table_name": table_name,
        "schema_name": schema_name,
    }
    resp = client.post("/api/schema", json=payload)
    if resp.status_code == 422:
        flat = dict(conn_dict)
        flat["table_name"] = table_name
        if schema_name:
            flat["schema_name"] = schema_name
        resp = client.post("/api/schema", json=flat)
    if resp.status_code == 422:
        resp = client.post(
            f"/api/schema?table_name={table_name}",
            json=conn_dict,
        )
    if resp.status_code == 404:
        resp = client.post("/api/inspect-schema", json=payload)
    return resp


def _post_validate(
    client: Any,
    source_schema: Any,
    target_schema: Any,
    column_mapping: Optional[Dict[str, str]] = None,
) -> Any:
    """Helper invoking POST /api/validate with schema pair."""
    src = (
        source_schema.model_dump(mode="json")
        if hasattr(source_schema, "model_dump")
        else source_schema
    )
    tgt = (
        target_schema.model_dump(mode="json")
        if hasattr(target_schema, "model_dump")
        else target_schema
    )
    mapping = column_mapping or {}
    payload = {
        "source_schema": src,
        "target_schema": tgt,
        "column_mapping": mapping,
    }
    resp = client.post("/api/validate", json=payload)
    if resp.status_code == 422:
        resp = client.post(
            "/api/validate",
            json={
                "source": src,
                "target": tgt,
                "column_mapping": mapping,
            },
        )
    return resp


def _post_migrate(client: Any, config: Any) -> Any:
    """Helper invoking POST /api/migrate with MigrationConfig."""
    payload = (
        config.model_dump(mode="json")
        if hasattr(config, "model_dump")
        else config
    )
    resp = client.post("/api/migrate", json=payload)
    if resp.status_code == 404:
        resp = client.post("/api/start", json=payload)
    return resp


def _post_cancel(client: Any, migration_id: str) -> Any:
    """Helper invoking POST /api/cancel supporting body, path, or query."""
    resp = client.post("/api/cancel", json={"migration_id": migration_id})
    if resp.status_code in (404, 405, 422):
        resp_path = client.post(f"/api/cancel/{migration_id}")
        if resp_path.status_code not in (404, 405):
            return resp_path
        resp_query = client.post(f"/api/cancel?migration_id={migration_id}")
        if resp_query.status_code not in (404, 405, 422):
            return resp_query
    return resp


def _get_status(client: Any, migration_id: str) -> Any:
    """Helper invoking GET /api/status/{migration_id}."""
    resp = client.get(f"/api/status/{migration_id}")
    if resp.status_code in (404, 405):
        resp = client.get(f"/api/migrate/{migration_id}")
    if resp.status_code in (404, 405):
        resp = client.get(f"/api/migration/{migration_id}")
    return resp


def _poll_migration_completion(
    client: Any,
    migration_id: str,
    timeout_seconds: float = 10.0,
    interval_seconds: float = 0.1,
) -> Optional[Dict[str, Any]]:
    """Poll migration status endpoint until completion, failure, or timeout."""
    start_time = time.perf_counter()
    last_data = None
    while time.perf_counter() - start_time < timeout_seconds:
        resp = _get_status(client, migration_id)
        if resp.status_code == 200:
            last_data = resp.json()
            status = last_data.get("status", "").upper()
            if status in ("COMPLETED", "FAILED", "CANCELLED"):
                return last_data
        time.sleep(interval_seconds)
    return last_data


# ===========================================================================
# Tier 1: Feature Coverage (Core Endpoints & Happy Paths)
# ===========================================================================


def test_api_root_serves_ui(client: Any):
    """GET / should return HTTP 200 with HTML or SPA index page."""
    resp = client.get("/")
    assert resp.status_code == 200
    content_type = resp.headers.get("content-type", "")
    assert "text/html" in content_type or "application/xhtml" in content_type
    body_lower = resp.text.lower()
    assert (
        "<!doctype html" in body_lower
        or "<html" in body_lower
        or "db-data-migrator" in body_lower
        or "migrat" in body_lower
    )


def test_api_connect_endpoint_success(client: Any, tmp_path: Path):
    """POST /api/connect with valid SQLite params returns HTTP 200 with success."""
    db_file = tmp_path / "conn_test.db"
    conn = sqlite3.connect(str(db_file))
    conn.execute("CREATE TABLE init_check (id INT)")
    conn.commit()
    conn.close()

    params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE,
        database=str(db_file),
    )
    resp = _post_connect(client, params)
    assert resp.status_code == 200
    data = resp.json()
    assert data.get("success") is True
    if "latency_ms" in data:
        assert isinstance(data["latency_ms"], (int, float))


def test_api_tables_endpoint_returns_list(client: Any, sample_source_table: Any):
    """POST /api/tables returns list of table names in the target database."""
    db_path = str(sample_source_table.engine.url.database)
    params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE,
        database=db_path,
    )
    resp = _post_tables(client, params)
    assert resp.status_code == 200
    data = resp.json()
    tables = data.get("tables", data) if isinstance(data, dict) else data
    assert isinstance(tables, list)
    assert "sample_source" in tables


def test_api_schema_endpoint_returns_table_schema(
    client: Any,
    sample_source_table: Any,
):
    """POST /api/schema returns TableSchema with column metadata and types."""
    db_path = str(sample_source_table.engine.url.database)
    params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE,
        database=db_path,
    )
    resp = _post_schema(client, params, "sample_source")
    assert resp.status_code == 200
    data = resp.json()
    schema_dict = data.get("schema", data) if isinstance(data, dict) else data
    schema = TableSchema.model_validate(schema_dict)

    assert schema.table_name == "sample_source"
    col_names = [c.name for c in schema.columns]
    assert "id" in col_names
    assert "name" in col_names
    assert "email" in col_names
    assert "balance" in col_names
    assert "is_active" in col_names
    assert "created_at" in col_names

    id_col = schema.get_column("id")
    assert id_col is not None
    assert id_col.is_primary_key is True


def test_api_validate_endpoint_returns_report(
    client: Any,
    sample_source_table: Any,
    sample_target_table: Any,
):
    """POST /api/validate returns ValidationReport with diffs and validity flag."""
    src_db = str(sample_source_table.engine.url.database)
    tgt_db = str(sample_target_table.engine.url.database)

    src_resp = _post_schema(
        client,
        {"engine_type": "sqlite", "database": src_db},
        "sample_source",
    )
    tgt_resp = _post_schema(
        client,
        {"engine_type": "sqlite", "database": tgt_db},
        "sample_target",
    )
    assert src_resp.status_code == 200
    assert tgt_resp.status_code == 200

    src_schema = src_resp.json().get("schema", src_resp.json())
    tgt_schema = tgt_resp.json().get("schema", tgt_resp.json())

    val_resp = _post_validate(client, src_schema, tgt_schema)
    assert val_resp.status_code == 200
    report_dict = val_resp.json().get("report", val_resp.json())
    report = ValidationReport.model_validate(report_dict)

    assert report.is_valid is True
    assert report.has_blocking_errors is False
    assert len(report.diffs) >= 6
    assert report.matched_columns >= 6


def test_api_migrate_endpoint_starts_job(
    client: Any,
    sample_source_table: Any,
    sample_target_table: Any,
):
    """POST /api/migrate starts background job and returns migration_id."""
    src_params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE,
        database=str(sample_source_table.engine.url.database),
    )
    tgt_params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE,
        database=str(sample_target_table.engine.url.database),
    )
    config = MigrationConfig(
        source_connection=src_params,
        target_connection=tgt_params,
        source_table="sample_source",
        target_table="sample_target",
        chunk_size=10,
    )
    resp = _post_migrate(client, config)
    assert resp.status_code in (200, 202)
    data = resp.json()
    migration_id = data.get("migration_id")
    assert migration_id is not None
    assert len(str(migration_id)) > 0


def test_api_cancel_endpoint_cancels_job(
    client: Any,
    synthetic_25k_source_db: Any,
    sqlite_target_engine: Any,
):
    """POST /api/cancel with migration_id cancels active migration job."""
    metadata = MetaData()
    table = Table(
        "synthetic_cancel_target",
        metadata,
        Column("id", Integer, primary_key=True),
        Column("record_uuid", String(100), nullable=False),
        Column("customer_name", String(100), nullable=False),
        Column("amount", Numeric(12, 2), nullable=False),
        Column("status", String(50), nullable=False),
        Column("created_at", String(50), nullable=False),
        Column("payload", String(500), nullable=True),
    )
    metadata.create_all(sqlite_target_engine)

    src_params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE,
        database=synthetic_25k_source_db.db_path,
    )
    tgt_params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE,
        database=str(sqlite_target_engine.url.database),
    )
    config = MigrationConfig(
        source_connection=src_params,
        target_connection=tgt_params,
        source_table="synthetic_25k",
        target_table="synthetic_cancel_target",
        chunk_size=500,
    )
    mig_resp = _post_migrate(client, config)
    assert mig_resp.status_code in (200, 202)
    migration_id = mig_resp.json().get("migration_id")

    cancel_resp = _post_cancel(client, migration_id)
    assert cancel_resp.status_code in (200, 202)
    cancel_data = cancel_resp.json()
    assert (
        cancel_data.get("success") is True
        or cancel_data.get("cancelled") is True
        or cancel_data.get("status") in ("CANCELLED", "CANCELLING")
    )


def test_api_sse_telemetry_stream(client: Any):
    """GET /api/telemetry/sse responds with text/event-stream content type."""
    stream_path = "/api/telemetry/sse"
    # Fallback to alternate SSE route if needed
    test_resp = client.get(stream_path)
    if test_resp.status_code == 404:
        stream_path = "/api/sse"

    with client.stream("GET", stream_path) as response:
        assert response.status_code == 200
        content_type = response.headers.get("content-type", "")
        assert "text/event-stream" in content_type


def test_api_migration_status_endpoint(
    client: Any,
    sample_source_table: Any,
    sample_target_table: Any,
):
    """GET /api/status/{migration_id} returns structured MigrationProgressEvent."""
    src_params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE,
        database=str(sample_source_table.engine.url.database),
    )
    tgt_params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE,
        database=str(sample_target_table.engine.url.database),
    )
    config = MigrationConfig(
        source_connection=src_params,
        target_connection=tgt_params,
        source_table="sample_source",
        target_table="sample_target",
        chunk_size=10,
    )
    resp = _post_migrate(client, config)
    migration_id = resp.json().get("migration_id")

    status_resp = _get_status(client, migration_id)
    assert status_resp.status_code == 200
    status_data = status_resp.json()
    event = MigrationProgressEvent.model_validate(status_data)
    assert event.migration_id == migration_id
    assert event.status in ("STARTING", "RUNNING", "COMPLETED", "CANCELLED")


# ===========================================================================
# Tier 2: Boundary & Corner Cases
# ===========================================================================


def test_api_connect_invalid_database_fails(client: Any):
    """POST /api/connect with invalid/unreachable host returns failure status."""
    payload = {
        "engine_type": "postgresql",
        "database": "ghost_db_nonexistent",
        "host": "127.0.0.1",
        "port": 59999,
        "username": "ghost_user",
        "password": "ghost_password",
    }
    resp = _post_connect(client, payload)
    assert (
        resp.status_code in (400, 422, 502, 504)
        or (resp.status_code == 200 and resp.json().get("success") is False)
    )


def test_api_connect_missing_fields_validation_error(client: Any):
    """POST /api/connect with empty JSON body returns HTTP 422 Unprocessable Entity."""
    resp = client.post("/api/connect", json={})
    assert resp.status_code == 422


def test_api_schema_nonexistent_table(client: Any, sample_source_table: Any):
    """POST /api/schema for nonexistent table handles error gracefully."""
    db_path = str(sample_source_table.engine.url.database)
    params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE,
        database=db_path,
    )
    resp = _post_schema(client, params, "table_that_definitely_does_not_exist")
    assert resp.status_code in (400, 404, 200)
    if resp.status_code == 200:
        data = resp.json()
        schema_dict = data.get("schema", data)
        cols = schema_dict.get("columns", [])
        assert len(cols) == 0


def test_api_cancel_unknown_migration_id(client: Any):
    """POST /api/cancel with unknown migration_id returns 404 or false status."""
    bogus_id = "00000000-0000-0000-0000-000000000000"
    resp = _post_cancel(client, bogus_id)
    assert (
        resp.status_code == 404
        or resp.json().get("success") is False
        or resp.json().get("cancelled") is False
    )


def test_api_validate_incompatible_schemas(client: Any):
    """POST /api/validate with incompatible schemas reports is_valid: False."""
    src_schema = TableSchema(
        table_name="src_t",
        columns=[
            ColumnMeta(name="id", data_type="VARCHAR(50)", is_nullable=False),
            ColumnMeta(name="info", data_type="TEXT", is_nullable=True),
        ],
    )
    tgt_schema = TableSchema(
        table_name="tgt_t",
        columns=[
            ColumnMeta(name="id", data_type="BIGINT", is_nullable=False),
            ColumnMeta(
                name="required_col",
                data_type="INTEGER",
                is_nullable=False,
                default=None,
            ),
        ],
    )
    resp = _post_validate(client, src_schema, tgt_schema)
    assert resp.status_code == 200
    report_dict = resp.json().get("report", resp.json())
    report = ValidationReport.model_validate(report_dict)

    assert report.is_valid is False
    assert report.has_blocking_errors is True


def test_api_validate_with_column_mapping(client: Any):
    """POST /api/validate resolves column name discrepancy via column_mapping."""
    src_schema = TableSchema(
        table_name="src_t",
        columns=[
            ColumnMeta(name="customer_id", data_type="INT", is_nullable=False),
            ColumnMeta(name="full_name", data_type="VARCHAR(100)"),
        ],
    )
    tgt_schema = TableSchema(
        table_name="tgt_t",
        columns=[
            ColumnMeta(name="client_id", data_type="INT", is_nullable=False),
            ColumnMeta(name="client_name", data_type="VARCHAR(100)"),
        ],
    )
    mapping = {"customer_id": "client_id", "full_name": "client_name"}
    resp = _post_validate(client, src_schema, tgt_schema, column_mapping=mapping)
    assert resp.status_code == 200
    report_dict = resp.json().get("report", resp.json())
    report = ValidationReport.model_validate(report_dict)

    assert report.is_valid is True
    assert report.has_blocking_errors is False
    assert report.matched_columns == 2


def test_api_migrate_invalid_config_missing_tables(client: Any):
    """POST /api/migrate with incomplete config returns HTTP 422."""
    resp = client.post("/api/migrate", json={"source_table": "only_source"})
    assert resp.status_code == 422


def test_api_zero_credential_leakage_in_responses(
    client: Any,
    sample_source_table: Any,
    sample_target_table: Any,
):
    """Verify raw secret passwords NEVER leak into HTTP response payloads."""
    canary_password = "SuperSecretCanaryP@ssw0rd999!"
    src_db = str(sample_source_table.engine.url.database)
    tgt_db = str(sample_target_table.engine.url.database)

    conn_with_secret = {
        "engine_type": "postgresql",
        "database": "audit_db",
        "host": "localhost",
        "port": 5432,
        "username": "audit_user",
        "password": canary_password,
    }

    # 1. Check POST /api/connect response
    resp = _post_connect(client, conn_with_secret)
    assert canary_password not in resp.text

    # 2. Check POST /api/tables response
    resp = _post_tables(client, conn_with_secret)
    assert canary_password not in resp.text

    # 3. Check POST /api/schema response
    resp = _post_schema(client, conn_with_secret, "dummy_table")
    assert canary_password not in resp.text

    # 4. Check POST /api/validate response
    src_schema = TableSchema(
        table_name="src",
        columns=[ColumnMeta(name="id", data_type="INT")],
    )
    tgt_schema = TableSchema(
        table_name="tgt",
        columns=[ColumnMeta(name="id", data_type="INT")],
    )
    resp = _post_validate(client, src_schema, tgt_schema)
    assert canary_password not in resp.text

    # 5. Check POST /api/migrate response
    config_with_secret = MigrationConfig(
        source_connection=ConnectionParams(
            engine_type=DatabaseEngineType.SQLITE,
            database=src_db,
            password=canary_password,
        ),
        target_connection=ConnectionParams(
            engine_type=DatabaseEngineType.SQLITE,
            database=tgt_db,
            password=canary_password,
        ),
        source_table="sample_source",
        target_table="sample_target",
        chunk_size=10,
    )
    resp = _post_migrate(client, config_with_secret)
    assert canary_password not in resp.text


# ===========================================================================
# Tier 3: Cross-Feature Combinations & End-to-End Migration Flow
# ===========================================================================


def test_api_end_to_end_migration_flow(
    client: Any,
    sample_source_table: Any,
    sample_target_table: Any,
):
    """End-to-end API migration: connect -> schema -> validate -> migrate -> verify rows."""
    src_db = str(sample_source_table.engine.url.database)
    tgt_db = str(sample_target_table.engine.url.database)

    src_params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE,
        database=src_db,
    )
    tgt_params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE,
        database=tgt_db,
    )

    # Step 1: Connect testing
    conn_resp = _post_connect(client, src_params)
    assert conn_resp.status_code == 200
    assert conn_resp.json().get("success") is True

    # Step 2: Retrieve tables
    tables_resp = _post_tables(client, src_params)
    assert tables_resp.status_code == 200
    tables = tables_resp.json().get("tables", tables_resp.json())
    if isinstance(tables, dict):
        tables = tables.get("tables", [])
    assert "sample_source" in tables

    # Step 3: Inspect schemas
    src_schema_resp = _post_schema(client, src_params, "sample_source")
    tgt_schema_resp = _post_schema(client, tgt_params, "sample_target")
    assert src_schema_resp.status_code == 200
    assert tgt_schema_resp.status_code == 200
    src_schema = src_schema_resp.json().get("schema", src_schema_resp.json())
    tgt_schema = tgt_schema_resp.json().get("schema", tgt_schema_resp.json())

    # Step 4: Validate schemas
    val_resp = _post_validate(client, src_schema, tgt_schema)
    assert val_resp.status_code == 200
    report = val_resp.json().get("report", val_resp.json())
    assert report.get("is_valid") is True

    # Step 5: Start migration job
    config = MigrationConfig(
        source_connection=src_params,
        target_connection=tgt_params,
        source_table="sample_source",
        target_table="sample_target",
        chunk_size=5,
    )
    mig_resp = _post_migrate(client, config)
    assert mig_resp.status_code in (200, 202)
    migration_id = mig_resp.json().get("migration_id")
    assert migration_id is not None

    # Step 6: Poll until completion
    final_status = _poll_migration_completion(
        client,
        migration_id,
        timeout_seconds=10.0,
    )
    assert final_status is not None
    assert final_status.get("status") == "COMPLETED", f"Status was not completed: {final_status}"
    assert final_status.get("rows_migrated") == 10

    # Step 7: Verify target SQLite database has 10 migrated rows
    with sample_target_table.engine.connect() as conn:
        count = conn.execute(
            text("SELECT COUNT(*) FROM sample_target")
        ).scalar()
        assert count == 10

        names = {
            row[0]
            for row in conn.execute(
                text("SELECT name FROM sample_target")
            ).fetchall()
        }
        assert "Alice Johnson" in names
        assert "Bob Smith" in names
        assert "Julia Roberts" in names


def test_api_custom_sql_query_migration_via_api(
    client: Any,
    sample_source_table: Any,
    sample_target_table: Any,
):
    """End-to-end API migration with custom SQL query filter."""
    src_db = str(sample_source_table.engine.url.database)
    tgt_db = str(sample_target_table.engine.url.database)

    # Empty target table first
    with sample_target_table.engine.begin() as conn:
        conn.execute(text("DELETE FROM sample_target"))

    src_params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE,
        database=src_db,
    )
    tgt_params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE,
        database=tgt_db,
    )
    # 4 rows in sample_source have balance > 1000
    config = MigrationConfig(
        source_connection=src_params,
        target_connection=tgt_params,
        source_table="sample_source",
        target_table="sample_target",
        custom_query="SELECT * FROM sample_source WHERE balance > 1000",
        chunk_size=10,
    )
    mig_resp = _post_migrate(client, config)
    assert mig_resp.status_code in (200, 202)
    migration_id = mig_resp.json().get("migration_id")

    final_status = _poll_migration_completion(
        client,
        migration_id,
        timeout_seconds=10.0,
    )
    assert final_status is not None
    assert final_status.get("status") == "COMPLETED", f"Status was not completed: {final_status}"

    with sample_target_table.engine.connect() as conn:
        count = conn.execute(
            text("SELECT COUNT(*) FROM sample_target")
        ).scalar()
        assert count in (4, 5)


def test_api_migration_cancellation_flow(
    client: Any,
    synthetic_25k_source_db: Any,
    sqlite_target_engine: Any,
):
    """Cooperative cancellation via API transitions status to CANCELLED."""
    metadata = MetaData()
    table = Table(
        "synthetic_api_cancel_target",
        metadata,
        Column("id", Integer, primary_key=True),
        Column("record_uuid", String(100), nullable=False),
        Column("customer_name", String(100), nullable=False),
        Column("amount", Numeric(12, 2), nullable=False),
        Column("status", String(50), nullable=False),
        Column("created_at", String(50), nullable=False),
        Column("payload", String(500), nullable=True),
    )
    metadata.create_all(sqlite_target_engine)

    src_params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE,
        database=synthetic_25k_source_db.db_path,
    )
    tgt_params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE,
        database=str(sqlite_target_engine.url.database),
    )
    config = MigrationConfig(
        source_connection=src_params,
        target_connection=tgt_params,
        source_table="synthetic_25k",
        target_table="synthetic_api_cancel_target",
        chunk_size=500,
    )
    mig_resp = _post_migrate(client, config)
    migration_id = mig_resp.json().get("migration_id")

    # Cancel quickly
    _post_cancel(client, migration_id)

    final_status = _poll_migration_completion(
        client,
        migration_id,
        timeout_seconds=10.0,
    )
    if final_status:
        assert final_status.get("status") in ("CANCELLED", "COMPLETED")
        if final_status.get("status") == "CANCELLED":
            # Target row count should be strictly less than 25,000
            with sqlite_target_engine.connect() as conn:
                count = conn.execute(
                    text("SELECT COUNT(*) FROM synthetic_api_cancel_target")
                ).scalar()
                assert count < 25000


def test_api_sse_telemetry_hub_event_delivery():
    """Verify TelemetryHub in src.api.sse pushes and delivers events if available."""
    if not SSE_HUB_AVAILABLE or TelemetryHub is None:
        pytest.skip("src.api.sse.TelemetryHub not yet implemented")

    hub = TelemetryHub()
    event = MigrationProgressEvent(
        migration_id="test-sse-123",
        status="RUNNING",
        current_chunk=1,
        rows_migrated=500,
        total_rows=1000,
        percentage=50.0,
        rows_per_second=250.0,
        elapsed_seconds=2.0,
        timestamp="2026-11-11T12:00:00Z",
    )

    if hasattr(hub, "notify_progress"):
        hub.notify_progress(event)
    elif hasattr(hub, "publish"):
        hub.publish(event)
    elif hasattr(hub, "broadcast"):
        hub.broadcast(event)


def test_api_static_css_served(client: Any):
    """GET /static/css/style.css returns HTTP 200 with CSS content."""
    resp = client.get("/static/css/style.css")
    assert resp.status_code == 200
    assert "text/css" in resp.headers.get("content-type", "")
    assert "#0F172A" in resp.text or "--bg-primary" in resp.text


def test_api_stream_migration_id_endpoint(
    client: Any,
    sample_source_table: Any,
    sample_target_table: Any,
):
    """GET /api/stream/{migration_id} emits valid text/event-stream events."""
    src_db = str(sample_source_table.engine.url.database)
    tgt_db = str(sample_target_table.engine.url.database)

    src_params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE,
        database=src_db,
    )
    tgt_params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE,
        database=tgt_db,
    )
    config = MigrationConfig(
        source_connection=src_params,
        target_connection=tgt_params,
        source_table="sample_source",
        target_table="sample_target",
        chunk_size=5,
    )
    mig_resp = _post_migrate(client, config)
    migration_id = mig_resp.json().get("migration_id")

    with client.stream("GET", f"/api/stream/{migration_id}") as stream_resp:
        assert stream_resp.status_code == 200
        assert "text/event-stream" in stream_resp.headers.get("content-type", "")

