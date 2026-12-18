# Project: DB Data Migrator

## Architecture
Decoupled SOLID architecture for cross-database schema inspection and chunked data migration between PostgreSQL, Microsoft SQL Server, and SQLite.
The application operates in dual execution modes: as a local web service (FastAPI + Uvicorn with auto-browser launch) and as a standalone single-file executable (`.exe` via PyInstaller).
It features zero credential persistence, streaming with server-side cursors ($O(\text{chunk\_size})$ RAM), a comprehensive schema diff and type compatibility matrix, and a real-time Dark Slate telemetry UI powered by Server-Sent Events (SSE).

```
[ Browser UI (Dark Slate / Segoe UI) ]
         │ (HTTP / SSE)
         ▼
[ FastAPI App (Localhost:8000) ]
         │
         ▼
[ MigrationCoordinator ] ────► [ ISchemaValidator (Type & Truncation Matrix) ]
         │
         ├───► [ IDatabaseAdapterFactory ] ──► [ IDatabaseAdapter (PG / MSSQL / SQLite) ]
         │
         ├───► [ ChunkedDataExtractor (Server Cursors / yield_per) ]
         │
         ├───► [ BatchDataLoader (Atomic Transactions / bulk_insert) ]
         │
         └───► [ IMigrationObserver ] ──────► [ SSE Telemetry Hub ]
```

## Feature Inventory
| # | Feature | Description | Milestone | Source |
|---|---------|-------------|-----------|--------|
| 1 | Core SOLID Contracts & Interfaces | `IDatabaseAdapter`, `ISchemaValidator`, `IMigrationObserver`, `IMigrationCoordinator` | M1 | R1 / Survey 1 |
| 2 | Volatile In-Memory Models | `ConnectionParams` (SecretStr), `TableSchema`, `ColumnMeta`, `ValidationReport`, `MigrationConfig` | M1 | R1 / Survey 1 |
| 3 | Base Adapter & Reflection Engine | SQLAlchemy 2.0 reflection engine, connection URL creation, credential masking | M1 | R1 / Survey 1 |
| 4 | SQLite Adapter | Full local SQLite adapter for testing, memory DBs, and offline mode | M1 | R1 / Survey 1 |
| 5 | PostgreSQL Adapter | `psycopg2` dialect, named server-side cursors in transaction blocks | M1 | R1 / Survey 1 |
| 6 | SQL Server Adapter | `pyodbc` dialect, `ODBC Driver 17 for SQL Server`, `fast_executemany=True`, identity handling | M1 | R1 / Survey 1 |
| 7 | Database Adapter Factory | Open/Closed extensible factory for database adapter instantiation | M1 | R1 / Survey 1 |
| 8 | Canonical Type Classification | Integer, Float, Decimal, String, DateTime, Boolean, UUID, Binary, JSON families | M2 | R2 / Survey 1 |
| 9 | Truncation & Risk Diff Engine | Column-by-column diff, length/precision comparison, missing columns, blocking errors | M2 | R2 / Survey 1 |
| 10 | Chunked Data Extractor | `yield_per`, `stream_results=True`, server cursors, custom SQL query support | M2 | R3 / Survey 2 |
| 11 | Batch Data Loader | Bulk transactional insert, chunk rollbacks, type coercion, identity column support | M2 | R3 / Survey 2 |
| 12 | Migration Coordinator | Pipeline orchestration, background thread execution, cooperative cancellation token | M2 | R3 / Survey 2 |
| 13 | FastAPI Endpoints & App | `/api/connect`, `/api/tables`, `/api/schema`, `/api/validate`, `/api/migrate`, `/api/cancel` | M3 | R4 / Survey 2 |
| 14 | SSE Telemetry Hub | Thread-to-async event queue bridge, `progress`, `log`, `completed`, `cancelled` events | M3 | R5 / Survey 3 |
| 15 | Dark Slate Telemetry UI | Single Page App (`index.html`, `style.css`, `app.js`, `schema_diff.js`, `monitor.js`) | M3 | R5 / Survey 3 |
| 16 | CLI Launcher & Browser Auto-open | `src/main.py` with socket polling, race-free browser open, silent stdio in windowed mode | M3 | R4 / Survey 2 |
| 17 | PyInstaller Standalone Packaging | `build_exe.py` script bundling static assets (`sys._MEIPASS`), drivers, and dependencies into `.exe` | M4 | R4 / Survey 2 |
| 18 | Static Analysis & Quality Config | `.flake8`, `mypy.ini`, 0 critical issues on codebase | M4 | R6 / Survey 3 |
| 19 | Zero-Persistence Security Audit | Tests proving credentials never leak to disk, files, or logs; pip-audit vulnerability scan | M4 | R1, R6 / Survey 3 |
| 20 | Automated 25,000-Row SQLite Benchmark | Synthetic test transferring 25k records with 100% data integrity and stable RSS memory | M5 | R6 / Survey 3 |
| 21 | Full Test Suite & E2E Acceptance | All unit, integration, and E2E tests passing 100% | M5 | Acceptance / Survey 1-3 |

## Milestones
| # | Name | Scope | Dependencies | Status |
|---|------|-------|-------------|--------|
| M1 | Core Models, Interfaces & Adapters | Features 1-7 (`src/core/interfaces.py`, `src/core/models.py`, `src/adapters/`) | None | DONE |
| M2 | Schema Matrix & Streaming Pipeline | Features 8-12 (`src/core/validator.py`, `src/migration/`, `src/core/coordinator.py`) | M1 | DONE (Code Complete, 63/63 tests pass, flake8/mypy clean) |
| M3 | FastAPI Service, SSE & Web UI | Features 13-16 (`src/api/`, `src/web/`, `src/main.py`) | M1, M2 | DONE (Code Complete, 23/23 API tests pass, 99/99 full suite pass, flake8/mypy clean) |
| M4 | Standalone Packaging & Security Hardening | Features 17-19 (`build_exe.py`, security tests, lint/type configs) | M3 | DONE (132.5MB .exe generated, 106/106 tests pass, flake8/mypy clean) |
| M5 | Final E2E Acceptance & 25k Benchmark | Features 20-21 (25,000 row test, 100% E2E test pass, zero audit flags) | M1-M4, TEST_READY.md | DONE (106/106 tests pass, 25k benchmark verified, Reviewer APPROVE, Challenger APPROVE, Auditor CLEAN) |

## Interface Contracts

### `src.core.interfaces.IDatabaseAdapter` ↔ `src.core.coordinator.MigrationCoordinator`
- `test_connection() -> Dict[str, Any]`: Returns `{"success": bool, "latency_ms": float, "message": str}`.
- `get_tables(schema_name: Optional[str] = None) -> List[str]`: Returns table names.
- `get_table_schema(table_name: str, schema_name: Optional[str] = None) -> TableSchema`: Returns column definitions and primary keys.
- `get_row_count(table_name: str, schema_name: Optional[str] = None, filter_query: Optional[str] = None) -> int`: Returns row count.
- `stream_query(query: str, chunk_size: int = 10000) -> Iterator[List[Dict[str, Any]]]`: Yields chunks of dict records.
- `bulk_insert(table_name: str, rows: List[Dict[str, Any]], schema_name: Optional[str] = None) -> int`: Bulk inserts records, returns count.
- `close() -> None`: Disposes connection pool.

### `src.core.validator.ISchemaValidator` ↔ `src.core.coordinator.MigrationCoordinator`
- `validate(source_schema: TableSchema, target_schema: TableSchema, column_mapping: Optional[Dict[str, str]] = None) -> ValidationReport`:
  Returns structured report containing diffs, truncation risks, and blocking status.

### `src.core.coordinator.MigrationCoordinator` ↔ `src.api.sse.TelemetryHub`
- `IMigrationObserver.notify_progress(event: MigrationProgressEvent) -> None`: Pushes progress event into thread-safe async queue.
- `ICancellationToken.is_cancelled() -> bool`: Cooperative cancellation flag.

## Code Layout
```
db-data-migrator/
├── requirements.txt                  # Locked dependencies
├── build_exe.py                      # Standalone PyInstaller build script
├── README.md                         # Documentation
├── .flake8                           # Flake8 lint configuration
├── mypy.ini                          # Mypy type-checking configuration
├── src/
│   ├── __init__.py
│   ├── main.py                       # Application entrypoint (auto-browser launch, uvicorn server)
│   ├── core/
│   │   ├── __init__.py
│   │   ├── interfaces.py             # SOLID contracts (IDatabaseAdapter, ISchemaValidator, etc.)
│   │   ├── models.py                 # Pydantic models (ConnectionParams, TableSchema, ColumnDiff, etc.)
│   │   ├── validator.py              # SchemaValidator and Canonical Type Compatibility Matrix
│   │   └── coordinator.py            # MigrationCoordinator with background thread and cancellation
│   ├── adapters/
│   │   ├── __init__.py
│   │   ├── base.py                   # BaseDatabaseAdapter (SQLAlchemy reflection and connection pool)
│   │   ├── factory.py                # DatabaseAdapterFactory
│   │   ├── postgres.py               # PostgreSQLAdapter
│   │   ├── sqlserver.py              # SQLServerAdapter
│   │   └── sqlite.py                 # SQLiteAdapter
│   ├── migration/
│   │   ├── __init__.py
│   │   ├── extractor.py              # ChunkedDataExtractor (server-side cursors, yield_per)
│   │   └── loader.py                 # BatchDataLoader (atomic bulk insertion, identity handling)
│   ├── api/
│   │   ├── __init__.py
│   │   ├── routes.py                 # FastAPI HTTP endpoints
│   │   └── sse.py                    # Server-Sent Events telemetry broadcaster
│   └── web/
│       ├── index.html                # Professional Dark Slate UI
│       ├── css/
│       │   └── style.css             # Dark Slate styling (#0F172A, #1E293B, #182234, Segoe UI)
│       └── js/
│           ├── app.js                # Tabs, connection tests, migration configuration
│           ├── schema_diff.js        # Schema Diff viewer with status badges
│           └── monitor.js            # Live telemetry dashboard, speed, ETA, and filtered logs
└── tests/
    ├── __init__.py
    ├── conftest.py                   # Synthetic SQLite database fixtures
    ├── test_adapters.py              # Unit tests for database adapters
    ├── test_validator.py             # Unit tests for schema validation matrix
    ├── test_extractor_loader.py      # Chunked streaming integration tests
    ├── test_synthetic_25k.py         # 25,000-row SQLite streaming & memory stability benchmark
    ├── test_api.py                   # FastAPI endpoints integration tests
    └── test_security.py              # Zero credential persistence & password masking tests
```
