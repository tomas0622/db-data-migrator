"""Pytest fixtures and configuration for db-data-migrator test suite."""

from datetime import datetime
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
import sys
from typing import Any, Callable, Dict, Generator, List, Optional

from pydantic import BaseModel, Field, SecretStr
import pytest
from sqlalchemy import (
    Boolean,
    Column,
    DateTime,
    Engine,
    Integer,
    MetaData,
    Numeric,
    String,
    Table,
    Text,
    create_engine,
    insert,
)

# Ensure project root is in sys.path
PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

# Import models from src.core.models if available; fallback to specifications
try:
    from src.core.models import (
        ColumnMeta as SrcColumnMeta,
        ConnectionParams as SrcConnectionParams,
        DatabaseEngineType as SrcDatabaseEngineType,
        TableSchema as SrcTableSchema,
    )

    SRC_MODELS_AVAILABLE = True
    ColumnMeta = SrcColumnMeta
    ConnectionParams = SrcConnectionParams
    TableSchema = SrcTableSchema
    DatabaseEngineType = SrcDatabaseEngineType
except (ImportError, ModuleNotFoundError):
    SRC_MODELS_AVAILABLE = False
    from enum import Enum

    class DatabaseEngineType(str, Enum):
        SQLITE = "sqlite"
        POSTGRESQL = "postgresql"
        SQLSERVER = "sqlserver"

    class ColumnMeta(BaseModel):
        name: str
        data_type: str
        raw_type: str = ""
        is_nullable: bool = True
        is_primary_key: bool = False
        length: Optional[int] = None
        precision: Optional[int] = None
        scale: Optional[int] = None

    class TableSchema(BaseModel):
        table_name: str
        schema_name: Optional[str] = None
        columns: List[ColumnMeta] = Field(default_factory=list)
        primary_keys: List[str] = Field(default_factory=list)
        estimated_row_count: Optional[int] = None

    class ConnectionParams(BaseModel):
        engine_type: DatabaseEngineType = DatabaseEngineType.SQLITE
        database: str
        host: Optional[str] = None
        port: Optional[int] = None
        username: Optional[str] = None
        password: Optional[SecretStr] = None
        schema_name: Optional[str] = None
        driver: Optional[str] = None
        extra_params: Dict[str, Any] = Field(default_factory=dict)

        def get_raw_password(self) -> Optional[str]:
            return self.password.get_secret_value() if self.password else None


class TableFixture(str):
    """String subclass holding table name with table and seed metadata."""

    table: Table
    engine: Engine
    rows: List[Dict[str, Any]]

    def __new__(
        cls,
        name: str,
        table: Table,
        engine: Engine,
        rows: Optional[List[Dict[str, Any]]] = None,
    ):
        obj = super().__new__(cls, name)
        obj.table = table
        obj.engine = engine
        obj.rows = rows or []
        return obj


class SyntheticDbFixture:
    """Container for synthetic benchmark database metadata."""

    def __init__(
        self,
        engine: Engine,
        db_path: str,
        table_name: str,
        row_count: int,
        url: str,
    ):
        self.engine = engine
        self.db_path = db_path
        self.table_name = table_name
        self.row_count = row_count
        self.url = url

    def __getitem__(self, item: str) -> Any:
        return getattr(self, item)


@pytest.fixture
def sqlite_source_engine(tmp_path: Path) -> Generator[Engine, None, None]:
    """Temporary file-based SQLite SQLAlchemy engine for source database."""
    db_file = tmp_path / "source.db"
    engine = create_engine(f"sqlite:///{db_file.as_posix()}", echo=False)
    try:
        yield engine
    finally:
        engine.dispose()


@pytest.fixture
def sqlite_target_engine(tmp_path: Path) -> Generator[Engine, None, None]:
    """Temporary file-based SQLite SQLAlchemy engine for target database."""
    db_file = tmp_path / "target.db"
    engine = create_engine(f"sqlite:///{db_file.as_posix()}", echo=False)
    try:
        yield engine
    finally:
        engine.dispose()


@pytest.fixture
def sample_source_table(
    sqlite_source_engine: Engine,
) -> Generator[TableFixture, None, None]:
    """Table with varied types and 10 seed rows."""
    metadata = MetaData()
    table = Table(
        "sample_source",
        metadata,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("name", String(100), nullable=False),
        Column("email", String(255), nullable=True),
        Column("balance", Numeric(12, 2), nullable=False),
        Column("is_active", Boolean, nullable=False, default=True),
        Column("created_at", DateTime, nullable=False),
        Column("metadata_json", Text, nullable=True),
    )
    metadata.create_all(sqlite_source_engine)

    seed_rows = [
        {
            "name": "Alice Johnson",
            "email": "alice@example.com",
            "balance": Decimal("1500.50"),
            "is_active": True,
            "created_at": datetime(2025, 1, 10, 8, 30, 0),
            "metadata_json": json.dumps({"role": "admin", "department": "IT"}),
        },
        {
            "name": "Bob Smith",
            "email": "bob@example.org",
            "balance": Decimal("250.00"),
            "is_active": True,
            "created_at": datetime(2025, 1, 11, 9, 15, 0),
            "metadata_json": json.dumps({"role": "analyst", "tier": 2}),
        },
        {
            "name": "Charlie Brown",
            "email": "charlie@example.net",
            "balance": Decimal("0.00"),
            "is_active": False,
            "created_at": datetime(2025, 1, 12, 10, 0, 0),
            "metadata_json": json.dumps({"status": "suspended"}),
        },
        {
            "name": "Diana Prince",
            "email": "diana@themyscira.gov",
            "balance": Decimal("99999.99"),
            "is_active": True,
            "created_at": datetime(2025, 1, 13, 14, 20, 0),
            "metadata_json": json.dumps({"clearance": "top-secret"}),
        },
        {
            "name": "Evan Wright",
            "email": None,
            "balance": Decimal("12.34"),
            "is_active": True,
            "created_at": datetime(2025, 1, 14, 11, 45, 0),
            "metadata_json": None,
        },
        {
            "name": "Fiona Gallagher",
            "email": "fiona@chicago.edu",
            "balance": Decimal("543.21"),
            "is_active": False,
            "created_at": datetime(2025, 1, 15, 16, 5, 0),
            "metadata_json": json.dumps({"notes": "verified email"}),
        },
        {
            "name": "George Clark",
            "email": "george@clark.co",
            "balance": Decimal("8888.88"),
            "is_active": True,
            "created_at": datetime(2025, 1, 16, 12, 0, 0),
            "metadata_json": json.dumps({"tags": ["vip", "enterprise"]}),
        },
        {
            "name": "Hannah Abbott",
            "email": "hannah@hogwarts.org",
            "balance": Decimal("300.00"),
            "is_active": True,
            "created_at": datetime(2025, 1, 17, 13, 30, 0),
            "metadata_json": json.dumps({"house": "Hufflepuff"}),
        },
        {
            "name": "Ian Malcolm",
            "email": "ian@chaos.math",
            "balance": Decimal("4040.40"),
            "is_active": False,
            "created_at": datetime(2025, 1, 18, 17, 45, 0),
            "metadata_json": json.dumps({"theory": "butterfly-effect"}),
        },
        {
            "name": "Julia Roberts",
            "email": "julia@cinema.com",
            "balance": Decimal("75000.00"),
            "is_active": True,
            "created_at": datetime(2025, 1, 19, 18, 0, 0),
            "metadata_json": json.dumps({"awards": ["Oscar", "BAFTA"]}),
        },
    ]

    with sqlite_source_engine.begin() as conn:
        for r in seed_rows:
            conn.execute(insert(table).values(**r))

    yield TableFixture("sample_source", table, sqlite_source_engine, seed_rows)


@pytest.fixture
def sample_target_table(
    sqlite_target_engine: Engine,
) -> Generator[TableFixture, None, None]:
    """Identical schema on target engine with 0 rows."""
    metadata = MetaData()
    table = Table(
        "sample_target",
        metadata,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("name", String(100), nullable=False),
        Column("email", String(255), nullable=True),
        Column("balance", Numeric(12, 2), nullable=False),
        Column("is_active", Boolean, nullable=False, default=True),
        Column("created_at", DateTime, nullable=False),
        Column("metadata_json", Text, nullable=True),
    )
    metadata.create_all(sqlite_target_engine)
    yield TableFixture("sample_target", table, sqlite_target_engine, [])


@pytest.fixture
def synthetic_25k_source_db(
    tmp_path: Path,
) -> Generator[SyntheticDbFixture, None, None]:
    """Temporary SQLite database populated with 25,000 synthetic records."""
    db_file = tmp_path / "synthetic_25k.db"
    db_path_str = str(db_file)

    conn = sqlite3.connect(db_path_str)
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE synthetic_25k (
            id INTEGER PRIMARY KEY,
            record_uuid TEXT NOT NULL,
            customer_name TEXT NOT NULL,
            amount NUMERIC NOT NULL,
            status TEXT NOT NULL,
            created_at TEXT NOT NULL,
            payload TEXT
        )
    """)

    batch_size = 5000
    statuses = ["COMPLETED", "PENDING", "PROCESSING", "FAILED"]
    for chunk_start in range(1, 25001, batch_size):
        chunk_end = min(chunk_start + batch_size, 25001)
        records = [
            (
                i,
                f"uuid-{i:08d}-{i % 1000:04d}",
                f"Customer_{i}",
                round(float((i * 1.73) % 15000), 2),
                statuses[i % len(statuses)],
                "2025-01-01 12:00:00",
                f'{{"id": {i}, "tag": "benchmark", "active": true}}',
            )
            for i in range(chunk_start, chunk_end)
        ]
        cur.executemany(
            "INSERT INTO synthetic_25k VALUES (?, ?, ?, ?, ?, ?, ?)",
            records,
        )

    conn.commit()
    conn.close()

    engine = create_engine(f"sqlite:///{db_file.as_posix()}", echo=False)
    fixture_obj = SyntheticDbFixture(
        engine=engine,
        db_path=db_path_str,
        table_name="synthetic_25k",
        row_count=25000,
        url=f"sqlite:///{db_file.as_posix()}",
    )
    try:
        yield fixture_obj
    finally:
        engine.dispose()


@pytest.fixture
def mock_connection_params_factory() -> Callable[..., ConnectionParams]:
    """Helper generating valid ConnectionParams for SQLite, PG, SQLServer."""

    def _factory(
        engine: Optional[str] = None,
        **overrides: Any,
    ) -> ConnectionParams:
        raw_engine = (
            overrides.pop("engine_type", None)
            or engine
            or overrides.pop("engine", "sqlite")
        )
        engine_str = str(
            raw_engine.value if hasattr(raw_engine, "value") else raw_engine
        ).lower().strip()

        defaults: Dict[str, Any] = {}

        if engine_str in ("sqlite",):
            defaults = {
                "engine_type": (
                    DatabaseEngineType.SQLITE
                    if hasattr(DatabaseEngineType, "SQLITE")
                    else "sqlite"
                ),
                "database": ":memory:",
                "host": None,
                "port": None,
                "username": None,
                "password": None,
                "schema_name": None,
                "driver": None,
                "extra_params": {},
            }
        elif engine_str in ("postgres", "postgresql"):
            defaults = {
                "engine_type": (
                    DatabaseEngineType.POSTGRESQL
                    if hasattr(DatabaseEngineType, "POSTGRESQL")
                    else "postgresql"
                ),
                "database": "test_db",
                "host": "localhost",
                "port": 5432,
                "username": "postgres_user",
                "password": SecretStr("PostgresSecret123!"),
                "schema_name": "public",
                "driver": None,
                "extra_params": {},
            }
        elif engine_str in ("sqlserver", "mssql"):
            defaults = {
                "engine_type": (
                    DatabaseEngineType.SQLSERVER
                    if hasattr(DatabaseEngineType, "SQLSERVER")
                    else "sqlserver"
                ),
                "database": "test_db",
                "host": "localhost",
                "port": 1433,
                "username": "sa",
                "password": SecretStr("SqlServerStrongP@ss2026!"),
                "schema_name": "dbo",
                "driver": "ODBC Driver 17 for SQL Server",
                "extra_params": {},
            }
        else:
            defaults = {
                "engine_type": raw_engine,
                "database": "unknown_db",
                "host": "localhost",
                "port": 9999,
                "username": "user",
                "password": SecretStr("generic_secret"),
                "extra_params": {},
            }

        defaults.update(overrides)
        if "password" in defaults and isinstance(defaults["password"], str):
            defaults["password"] = SecretStr(defaults["password"])

        return ConnectionParams(**defaults)

    return _factory
