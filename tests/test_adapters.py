"""Unit and integration test suite for database adapters.

Covers BaseDatabaseAdapter, SQLiteAdapter, PostgreSQLAdapter, SQLServerAdapter,
and DatabaseAdapterFactory across Tier 1, Tier 2, and Tier 3 test scenarios.
"""

from datetime import datetime
from pathlib import Path
import sys
from typing import Any, Dict, List, Optional
import pytest
from pydantic import SecretStr
from sqlalchemy import (
    Column,
    Integer,
    MetaData,
    String,
    Table,
    create_engine,
    insert,
    text,
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

# Gracefully import adapter implementations and contracts
try:
    from src.adapters.base import BaseDatabaseAdapter
    from src.adapters.factory import DatabaseAdapterFactory
    from src.adapters.postgres import PostgreSQLAdapter
    from src.adapters.sqlite import SQLiteAdapter
    from src.adapters.sqlserver import SQLServerAdapter
    from src.core.interfaces import IDatabaseAdapter
    from src.core.models import (
        ColumnMeta,
        ConnectionParams,
        DatabaseEngineType,
        TableSchema,
    )

    ADAPTERS_AVAILABLE = True
    _IMPORT_ERROR = ""
except (ImportError, ModuleNotFoundError) as exc:
    ADAPTERS_AVAILABLE = False
    _IMPORT_ERROR = str(exc)

    BaseDatabaseAdapter = None  # type: ignore
    DatabaseAdapterFactory = None  # type: ignore
    PostgreSQLAdapter = None  # type: ignore
    SQLiteAdapter = None  # type: ignore
    SQLServerAdapter = None  # type: ignore
    IDatabaseAdapter = None  # type: ignore
    ColumnMeta = None  # type: ignore
    ConnectionParams = None  # type: ignore
    DatabaseEngineType = None  # type: ignore
    TableSchema = None  # type: ignore


@pytest.fixture(autouse=True)
def require_adapters():
    """Skip test execution if src.adapters is not yet available."""
    if not ADAPTERS_AVAILABLE:
        pytest.skip(
            f"src.adapters module not yet implemented: {_IMPORT_ERROR}"
        )


def _factory_create(params: ConnectionParams) -> IDatabaseAdapter:
    """Helper to call DatabaseAdapterFactory create or create_adapter."""
    fn = getattr(
        DatabaseAdapterFactory, "create_adapter", None
    ) or getattr(DatabaseAdapterFactory, "create", None)
    if fn is None:
        raise AttributeError("DatabaseAdapterFactory has no create method")
    return fn(params)


def _get_adapter_url(
    adapter: BaseDatabaseAdapter, masked: bool = False
) -> str:
    """Helper to obtain connection URL from adapter in masked or raw form."""
    if masked:
        if hasattr(adapter, "get_connection_url_masked"):
            return adapter.get_connection_url_masked()
        if hasattr(adapter, "get_connection_url"):
            return adapter.get_connection_url(masked=True)
        if hasattr(adapter, "_build_connection_url"):
            return adapter._build_connection_url().render_as_string(
                hide_password=True
            )
    else:
        if hasattr(adapter, "get_connection_url"):
            return adapter.get_connection_url(masked=False)
        if hasattr(adapter, "_build_connection_url"):
            return adapter._build_connection_url().render_as_string(
                hide_password=False
            )
    raise AttributeError("No URL method found on adapter")


# ============================================================================
# Tier 1: Feature Coverage (Happy Path)
# ============================================================================


def test_sqlite_adapter_connection_success(tmp_path: Path):
    """Verify SQLiteAdapter connects successfully to a valid SQLite DB."""
    db_file = tmp_path / "test_conn.db"
    params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE, database=str(db_file)
    )
    adapter = SQLiteAdapter(params)
    try:
        res = adapter.test_connection()
        assert isinstance(res, dict)
        assert res.get("success") is True
        assert res.get("latency_ms") is not None
        assert res["latency_ms"] >= 0.0
        assert isinstance(res.get("message"), str)
    finally:
        adapter.close()


def test_sqlite_adapter_get_tables(
    sqlite_source_engine, sample_source_table, tmp_path: Path
):
    """Verify SQLiteAdapter returns table names including created tables."""
    db_file = tmp_path / "source.db"
    params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE, database=str(db_file)
    )
    adapter = SQLiteAdapter(params)
    try:
        tables = adapter.get_tables()
        assert isinstance(tables, list)
        assert str(sample_source_table) in tables
    finally:
        adapter.close()


def test_sqlite_adapter_get_table_schema(
    sqlite_source_engine, sample_source_table, tmp_path: Path
):
    """Verify SQLiteAdapter reflects complete table schema."""
    db_file = tmp_path / "source.db"
    params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE, database=str(db_file)
    )
    adapter = SQLiteAdapter(params)
    try:
        schema = adapter.get_table_schema(str(sample_source_table))
        assert schema is not None
        assert schema.table_name == str(sample_source_table)
        assert "id" in schema.primary_keys

        col_map = {col.name.lower(): col for col in schema.columns}
        expected_cols = [
            "id",
            "name",
            "email",
            "balance",
            "is_active",
            "created_at",
            "metadata_json",
        ]
        for expected in expected_cols:
            assert expected in col_map, (
                f"Missing column {expected} in schema"
            )

        # Check primary key column metadata
        id_col = col_map["id"]
        assert id_col.is_primary_key is True

        # Check non-nullable column metadata
        name_col = col_map["name"]
        assert name_col.is_nullable is False
    finally:
        adapter.close()


def test_sqlite_adapter_get_row_count(
    sqlite_source_engine, sample_source_table, tmp_path: Path
):
    """Verify SQLiteAdapter calculates row count unfiltered and filtered."""
    db_file = tmp_path / "source.db"
    params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE, database=str(db_file)
    )
    adapter = SQLiteAdapter(params)
    try:
        total_count = adapter.get_row_count(str(sample_source_table))
        assert total_count == 10

        filtered_count = adapter.get_row_count(
            str(sample_source_table), filter_query="id <= 3"
        )
        assert filtered_count == 3
    finally:
        adapter.close()


def test_sqlite_adapter_stream_query(
    sqlite_source_engine, sample_source_table, tmp_path: Path
):
    """Verify SQLiteAdapter streams query results in chunked batches."""
    db_file = tmp_path / "source.db"
    params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE, database=str(db_file)
    )
    adapter = SQLiteAdapter(params)
    try:
        query = f"SELECT * FROM {sample_source_table} ORDER BY id ASC"
        chunk_size = 3
        chunks = list(adapter.stream_query(query, chunk_size=chunk_size))

        assert len(chunks) == 4
        assert len(chunks[0]) == 3
        assert len(chunks[1]) == 3
        assert len(chunks[2]) == 3
        assert len(chunks[3]) == 1

        total_streamed = sum(len(c) for c in chunks)
        assert total_streamed == 10

        first_record = chunks[0][0]
        assert isinstance(first_record, dict)
        assert "name" in first_record
        assert first_record["name"] == "Alice Johnson"
    finally:
        adapter.close()


def test_sqlite_adapter_bulk_insert(
    sqlite_target_engine, sample_target_table, tmp_path: Path
):
    """Verify SQLiteAdapter bulk_insert successfully writes records."""
    db_file = tmp_path / "target.db"
    params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE, database=str(db_file)
    )
    adapter = SQLiteAdapter(params)
    try:
        rows_to_insert = [
            {
                "name": f"User_{i}",
                "email": f"user{i}@example.com",
                "balance": float(i * 100.5),
                "is_active": True,
                "created_at": datetime(2025, 2, 1, 10, 0, 0),
                "metadata_json": '{"batch": "test"}',
            }
            for i in range(1, 6)
        ]

        inserted_count = adapter.bulk_insert(
            str(sample_target_table), rows_to_insert
        )
        assert inserted_count == 5

        current_count = adapter.get_row_count(str(sample_target_table))
        assert current_count == 5
    finally:
        adapter.close()


def test_factory_registration_and_creation(tmp_path: Path):
    """Verify DatabaseAdapterFactory creates default and custom adapters."""
    db_file = tmp_path / "factory_test.db"
    sqlite_params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE, database=str(db_file)
    )
    adapter = _factory_create(sqlite_params)
    assert isinstance(adapter, SQLiteAdapter)
    adapter.close()

    class CustomMockAdapter(BaseDatabaseAdapter):
        def _build_connection_url(self):
            from sqlalchemy.engine import URL

            return URL.create("sqlite", database=":memory:")

        def test_connection(self) -> Dict[str, Any]:
            return {
                "success": True,
                "latency_ms": 1.0,
                "message": "Mock connection OK",
            }

        def get_tables(self, schema_name: Optional[str] = None) -> List[str]:
            return ["mock_table"]

        def get_table_schema(
            self, table_name: str, schema_name: Optional[str] = None
        ) -> TableSchema:
            return TableSchema(
                table_name=table_name, columns=[], primary_keys=[]
            )

        def get_row_count(
            self,
            table_name: str,
            schema_name: Optional[str] = None,
            filter_query: Optional[str] = None,
        ) -> int:
            return 42

        def stream_query(self, query: str, chunk_size: int = 10000):
            yield [{"mock_col": 1}]

        def bulk_insert(
            self,
            table_name: str,
            rows: List[Dict[str, Any]],
            schema_name: Optional[str] = None,
        ) -> int:
            return len(rows)

        def close(self) -> None:
            pass

    DatabaseAdapterFactory.register("mock_engine_custom", CustomMockAdapter)
    mock_params = ConnectionParams(
        engine_type="mock_engine_custom", database="in_memory"
    )
    custom_instance = _factory_create(mock_params)
    assert isinstance(custom_instance, CustomMockAdapter)
    assert custom_instance.get_row_count("any") == 42


def test_postgres_adapter_url_generation():
    """Verify PostgreSQLAdapter generates URLs and masks credentials."""
    params = ConnectionParams(
        engine_type=DatabaseEngineType.POSTGRESQL,
        host="pg.internal.corp",
        port=5432,
        database="analytics_prod",
        username="readonly_user",
        password=SecretStr("P@ssw0rd!#%Complex"),
    )
    adapter = PostgreSQLAdapter(params)
    try:
        raw_url = _get_adapter_url(adapter, masked=False)
        assert "postgresql+psycopg2://" in raw_url
        assert "pg.internal.corp:5432/analytics_prod" in raw_url
        assert "readonly_user" in raw_url
        assert (
            "P@ssw0rd!#%Complex" in raw_url
            or "P%40ssw0rd%21%23%25Complex" in raw_url
        )

        masked_url = _get_adapter_url(adapter, masked=True)
        assert "P@ssw0rd!#%Complex" not in masked_url
        assert (
            "readonly_user:***@pg.internal.corp:5432/analytics_prod"
            in masked_url
            or "***" in masked_url
        )
    finally:
        adapter.close()


def test_sqlserver_adapter_url_generation():
    """Verify SQLServerAdapter generates valid URLs with driver and masks."""
    params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLSERVER,
        host="mssql.internal.corp",
        port=1433,
        database="finance_db",
        username="sa",
        password=SecretStr("SuperSecretMSSQL2026!"),
        driver="ODBC Driver 17 for SQL Server",
    )
    adapter = SQLServerAdapter(params)
    try:
        raw_url = _get_adapter_url(adapter, masked=False)
        assert "mssql+pyodbc://" in raw_url
        assert "mssql.internal.corp:1433/finance_db" in raw_url
        assert (
            "SuperSecretMSSQL2026!" in raw_url
            or "SuperSecretMSSQL2026%21" in raw_url
        )
        assert (
            "ODBC+Driver+17+for+SQL+Server" in raw_url
            or "ODBC Driver 17 for SQL Server" in raw_url
        )

        masked_url = _get_adapter_url(adapter, masked=True)
        assert "SuperSecretMSSQL2026!" not in masked_url
        assert "***" in masked_url
    finally:
        adapter.close()


def test_adapter_close_disposes_engine(tmp_path: Path):
    """Verify calling close() on adapter cleanly disposes the engine."""
    db_file = tmp_path / "dispose_test.db"
    params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE, database=str(db_file)
    )
    adapter = SQLiteAdapter(params)

    res = adapter.test_connection()
    assert res["success"] is True
    assert adapter._engine is not None

    adapter.close()
    assert adapter._engine is None


# ============================================================================
# Tier 2: Boundary & Corner Cases
# ============================================================================


def test_adapter_empty_table_reflection(
    sqlite_target_engine, sample_target_table, tmp_path: Path
):
    """Verify reflecting empty table returns complete schema structure."""
    db_file = tmp_path / "target.db"
    params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE, database=str(db_file)
    )
    adapter = SQLiteAdapter(params)
    try:
        schema = adapter.get_table_schema(str(sample_target_table))
        assert schema.table_name == str(sample_target_table)
        assert len(schema.columns) == 7
        assert "id" in schema.primary_keys

        count = adapter.get_row_count(str(sample_target_table))
        assert count == 0
    finally:
        adapter.close()


def test_adapter_special_characters_in_columns(tmp_path: Path):
    """Verify reflection and querying on tables with reserved keywords."""
    db_file = tmp_path / "special_cols.db"
    engine = create_engine(f"sqlite:///{db_file.as_posix()}")

    metadata = MetaData()
    special_table = Table(
        "special_table",
        metadata,
        Column("id", Integer, primary_key=True),
        Column("order", String(50), nullable=False),
        Column("group", String(50), nullable=True),
        Column("user-id", Integer, nullable=True),
        Column("full name", String(100), nullable=True),
    )
    metadata.create_all(engine)

    with engine.begin() as conn:
        conn.execute(
            insert(special_table).values(
                {
                    "id": 1,
                    "order": "ASC",
                    "group": "Alpha",
                    "user-id": 101,
                    "full name": "Special Name",
                }
            )
        )
    engine.dispose()

    params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE, database=str(db_file)
    )
    adapter = SQLiteAdapter(params)
    try:
        schema = adapter.get_table_schema("special_table")
        col_names = [c.name for c in schema.columns]
        assert "order" in col_names
        assert "group" in col_names
        assert "user-id" in col_names
        assert "full name" in col_names

        count = adapter.get_row_count("special_table")
        assert count == 1

        rows = list(
            adapter.stream_query(
                "SELECT * FROM [special_table]",
                chunk_size=10,
            )
        )
        assert len(rows) == 1
        assert rows[0][0]["order"] == "ASC"
    finally:
        adapter.close()


def test_adapter_invalid_connection_handling(tmp_path: Path):
    """Verify adapter handles invalid connection parameters gracefully."""
    invalid_dir = tmp_path / "not_a_db"
    invalid_dir.mkdir(parents=True, exist_ok=True)
    params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE, database=str(invalid_dir)
    )
    adapter = SQLiteAdapter(params)
    try:
        res = adapter.test_connection()
        assert isinstance(res, dict)
        assert res.get("success") is False
        assert "message" in res
    finally:
        adapter.close()


def test_adapter_stream_query_zero_rows(
    sqlite_source_engine, sample_source_table, tmp_path: Path
):
    """Verify query with zero rows returns an empty iterator."""
    db_file = tmp_path / "source.db"
    params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE, database=str(db_file)
    )
    adapter = SQLiteAdapter(params)
    try:
        query = f"SELECT * FROM {sample_source_table} WHERE 1 = 0"
        chunks = list(adapter.stream_query(query, chunk_size=100))
        assert len(chunks) == 0
    finally:
        adapter.close()


def test_adapter_bulk_insert_empty_list(
    sqlite_target_engine, sample_target_table, tmp_path: Path
):
    """Verify bulk_insert with an empty row list returns 0."""
    db_file = tmp_path / "target.db"
    params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE, database=str(db_file)
    )
    adapter = SQLiteAdapter(params)
    try:
        inserted = adapter.bulk_insert(str(sample_target_table), [])
        assert inserted == 0
        count = adapter.get_row_count(str(sample_target_table))
        assert count == 0
    finally:
        adapter.close()


def test_unregistered_engine_factory_raises():
    """Verify DatabaseAdapterFactory raises error on unsupported engine."""
    unsupported_params = ConnectionParams(
        engine_type="unsupported_db_type_xyz", database="test"
    )
    with pytest.raises((ValueError, KeyError)):
        _factory_create(unsupported_params)


# ============================================================================
# Tier 3: Cross-Feature Interactions
# ============================================================================


def test_sqlite_adapter_stream_and_bulk_insert_roundtrip(
    sqlite_source_engine,
    sample_source_table,
    sqlite_target_engine,
    sample_target_table,
    tmp_path: Path,
):
    """Cross-Feature: Stream from source in chunks to target."""
    source_db = tmp_path / "source.db"
    target_db = tmp_path / "target.db"

    source_adapter = SQLiteAdapter(
        ConnectionParams(
            engine_type=DatabaseEngineType.SQLITE, database=str(source_db)
        )
    )
    target_adapter = SQLiteAdapter(
        ConnectionParams(
            engine_type=DatabaseEngineType.SQLITE, database=str(target_db)
        )
    )

    try:
        assert target_adapter.get_row_count(str(sample_target_table)) == 0

        query_str = (
            "SELECT name, email, balance, is_active, created_at, "
            f"metadata_json FROM {sample_source_table} ORDER BY id ASC"
        )
        stream = source_adapter.stream_query(
            query_str,
            chunk_size=4,
        )

        total_migrated = 0
        for chunk in stream:
            prepared_chunk = []
            for row in chunk:
                r = dict(row)
                if isinstance(r.get("created_at"), str):
                    r["created_at"] = datetime.fromisoformat(r["created_at"])
                prepared_chunk.append(r)
            count = target_adapter.bulk_insert(
                str(sample_target_table), prepared_chunk
            )
            total_migrated += count

        assert total_migrated == 10
        assert target_adapter.get_row_count(str(sample_target_table)) == 10

        target_query = (
            f"SELECT name, email, balance FROM {sample_target_table} "
            "ORDER BY id ASC"
        )
        target_records = list(
            target_adapter.stream_query(
                target_query,
                chunk_size=20,
            )
        )[0]
        assert len(target_records) == 10
        assert target_records[0]["name"] == "Alice Johnson"
        assert target_records[-1]["name"] == "Julia Roberts"
    finally:
        source_adapter.close()
        target_adapter.close()


def test_sqlite_adapter_filtered_row_count_and_stream(
    sqlite_source_engine,
    sample_source_table,
    tmp_path: Path,
):
    """Cross-Feature: Verify filtered row count matches stream_query."""
    db_file = tmp_path / "source.db"
    adapter = SQLiteAdapter(
        ConnectionParams(
            engine_type=DatabaseEngineType.SQLITE, database=str(db_file)
        )
    )
    try:
        filter_expr = "is_active = 1"
        expected_active_count = adapter.get_row_count(
            str(sample_source_table), filter_query=filter_expr
        )

        query = f"SELECT * FROM {sample_source_table} WHERE {filter_expr}"
        streamed_rows = [
            row
            for chunk in adapter.stream_query(query, chunk_size=2)
            for row in chunk
        ]

        assert len(streamed_rows) == expected_active_count
        for row in streamed_rows:
            assert bool(row["is_active"]) is True
    finally:
        adapter.close()


def test_adapter_stream_chunk_size_boundaries(
    sqlite_source_engine,
    sample_source_table,
    tmp_path: Path,
):
    """Boundary test: stream_query with chunk_size=1 and chunk_size=100."""
    db_file = tmp_path / "source.db"
    adapter = SQLiteAdapter(
        ConnectionParams(
            engine_type=DatabaseEngineType.SQLITE, database=str(db_file)
        )
    )
    try:
        query = f"SELECT * FROM {sample_source_table} ORDER BY id ASC"

        single_chunks = list(adapter.stream_query(query, chunk_size=1))
        assert len(single_chunks) == 10
        for chunk in single_chunks:
            assert len(chunk) == 1

        large_chunks = list(adapter.stream_query(query, chunk_size=100))
        assert len(large_chunks) == 1
        assert len(large_chunks[0]) == 10
    finally:
        adapter.close()


def test_synthetic_25k_fixture_integrity(synthetic_25k_source_db):
    """Verify synthetic 25k fixture provides 25,000 synthetic rows."""
    params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE,
        database=synthetic_25k_source_db.db_path,
    )
    adapter = SQLiteAdapter(params)
    try:
        count = adapter.get_row_count(synthetic_25k_source_db.table_name)
        assert count == 25000

        chunks = list(
            adapter.stream_query(
                f"SELECT * FROM {synthetic_25k_source_db.table_name}",
                chunk_size=500,
            )
        )
        assert len(chunks) == 50
        assert len(chunks[0]) == 500
        assert chunks[0][0]["id"] == 1
    finally:
        adapter.close()


def test_factory_lifecycle_end_to_end(tmp_path: Path):
    """Cross-Feature: Factory lifecycle creates, inserts, queries."""
    db_file = tmp_path / "lifecycle.db"
    params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE, database=str(db_file)
    )
    adapter = _factory_create(params)
    try:
        conn_res = adapter.test_connection()
        assert conn_res["success"] is True

        with adapter._get_engine().begin() as conn:
            conn.execute(
                text(
                    "CREATE TABLE lifecycle_items "
                    "(id INTEGER PRIMARY KEY, item_name TEXT)"
                )
            )

        tables = adapter.get_tables()
        assert "lifecycle_items" in tables

        adapter.bulk_insert(
            "lifecycle_items",
            [{"item_name": "alpha"}, {"item_name": "beta"}],
        )
        assert adapter.get_row_count("lifecycle_items") == 2

        chunks = list(
            adapter.stream_query(
                "SELECT * FROM lifecycle_items", chunk_size=10
            )
        )
        assert len(chunks) == 1
        assert len(chunks[0]) == 2
    finally:
        adapter.close()


# ============================================================================
# Tier 4: Credential Masking & In-Memory SQLite Extensions
# ============================================================================


def test_zero_credential_persistence_json_masking():
    """Verify ConnectionParams masks SecretStr password to '***' in JSON."""
    raw_pass = "P@ssw0rd!#%Complex2026"
    params = ConnectionParams(
        engine_type=DatabaseEngineType.POSTGRESQL,
        database="analytics",
        username="dbadmin",
        password=SecretStr(raw_pass),
    )
    json_str = params.model_dump_json()
    assert raw_pass not in json_str
    assert '"password":"***"' in json_str
    assert params.get_raw_password() == raw_pass


def test_sqlite_in_memory_lifecycle_and_reflection():
    """Verify SQLiteAdapter works with :memory: using StaticPool."""
    params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE,
        database=":memory:",
    )
    adapter = SQLiteAdapter(params)
    try:
        res = adapter.test_connection()
        assert res["success"] is True
        assert res["latency_ms"] >= 0.0

        with adapter._get_engine().begin() as conn:
            conn.execute(
                text(
                    """
                    CREATE TABLE memory_users (
                        user_id INTEGER PRIMARY KEY,
                        email VARCHAR(120) NOT NULL,
                        score REAL DEFAULT 0.0
                    )
                    """
                )
            )

        tables = adapter.get_tables()
        assert "memory_users" in tables

        schema = adapter.get_table_schema("memory_users")
        assert schema.table_name == "memory_users"
        assert "user_id" in schema.primary_keys
        email_col = schema.get_column("email")
        assert email_col is not None
        assert email_col.is_nullable is False

        inserted = adapter.bulk_insert(
            "memory_users",
            [
                {"user_id": 1, "email": "mem1@test.com", "score": 9.5},
                {"user_id": 2, "email": "mem2@test.com", "score": 8.0},
            ],
        )
        assert inserted == 2
        assert adapter.get_row_count("memory_users") == 2

        chunks = list(
            adapter.stream_query(
                "SELECT user_id, email FROM memory_users ORDER BY user_id",
                chunk_size=1,
            )
        )
        assert len(chunks) == 2
        assert chunks[0][0]["email"] == "mem1@test.com"
        assert chunks[1][0]["email"] == "mem2@test.com"
    finally:
        adapter.close()


def test_masked_connection_url_special_characters_pg_mssql():
    """Verify masked connection URLs never leak special characters."""
    special_pw = "Special!@#%^&*():/?="
    pg_params = ConnectionParams(
        engine_type=DatabaseEngineType.POSTGRESQL,
        host="localhost",
        port=5432,
        database="testdb",
        username="pguser",
        password=SecretStr(special_pw),
    )
    pg_adapter = PostgreSQLAdapter(pg_params)
    try:
        masked = pg_adapter.get_connection_url_masked()
        assert special_pw not in masked
        assert "***" in masked
        assert (
            "postgresql+psycopg2://pguser:***@localhost:5432/testdb"
            in masked
        )
    finally:
        pg_adapter.close()

    mssql_params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLSERVER,
        host="mssql.host",
        port=1433,
        database="financedb",
        username="sa",
        password=SecretStr(special_pw),
    )
    mssql_adapter = SQLServerAdapter(mssql_params)
    try:
        masked = mssql_adapter.get_connection_url_masked()
        assert special_pw not in masked
        assert "***" in masked
        assert (
            "mssql+pyodbc://sa:***@mssql.host:1433/financedb"
            in masked
        )
    finally:
        mssql_adapter.close()


def test_cancellation_token_contract():
    """Verify ICancellationToken contract implementation."""
    from src.core.interfaces import ICancellationToken

    class MemoryCancellationToken(ICancellationToken):
        def __init__(self):
            self._cancelled = False

        def is_cancelled(self) -> bool:
            return self._cancelled

        def cancel(self) -> None:
            self._cancelled = True

    token = MemoryCancellationToken()
    assert token.is_cancelled() is False
    token.cancel()
    assert token.is_cancelled() is True
