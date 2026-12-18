# DB Data Migrator

> High-performance, memory-bounded, cross-database data migration platform supporting PostgreSQL, Microsoft SQL Server, and SQLite with zero credential persistence, streaming chunked execution, schema validation matrix, and real-time Server-Sent Events (SSE) telemetry.

---

## Table of Contents
1. [Overview](#overview)
2. [Architecture & SOLID Design](#architecture--solid-design)
3. [Key Features](#key-features)
4. [Zero-Credential Persistence Security Guarantee](#zero-credential-persistence-security-guarantee)
5. [Dual Execution Modes](#dual-execution-modes)
   - [Mode 1: Local FastAPI Web Service](#mode-1-local-fastapi-web-service)
   - [Mode 2: Standalone Portable Executable](#mode-2-standalone-portable-executable)
6. [API Endpoints Reference](#api-endpoints-reference)
7. [Schema Validation & Canonical Type Matrix](#schema-validation--canonical-type-matrix)
8. [Code Layout](#code-layout)
9. [Verification & Quality Auditing](#verification--quality-auditing)
10. [License](#license)

---

## Overview

**DB Data Migrator** is engineered for enterprise database migration scenarios where stability, schema fidelity, memory predictability, and sensitive credential protection are paramount. Rather than loading entire datasets into memory or relying on ad-hoc dump scripts, it uses:

- **Server-Side Streaming Cursors**: Constant $O(\text{chunk\_size})$ RAM consumption regardless of table size (capable of processing multi-gigabyte or multi-million-row tables with minimal footprint).
- **Decoupled SOLID Architecture**: Clean interfaces separating adapters, extraction, batch loading, validation, and telemetry.
- **Volatile Credential Handling**: Database passwords and connection secrets are held only in volatile memory during active operations and masked (`***`) across all logging, serialization, and telemetry streams.
- **Dual Execution Topology**: Operates as a local FastAPI web server with automatic browser launch or compiles into a standalone `.exe` portable executable without requiring Python on the target host.

---

## Architecture & SOLID Design

The system strictly adheres to SOLID design principles:

- **Single Responsibility Principle (SRP)**: Each component has one distinct responsibility — `PostgreSQLAdapter` manages PG dialects, `ChunkedDataExtractor` streams rows, `BatchDataLoader` executes bulk inserts, `SchemaValidator` detects type/truncation mismatches, and `TelemetryHub` manages SSE queues.
- **Open/Closed Principle (OCP)**: New database engines (e.g., MySQL, Oracle) can be added by implementing `IDatabaseAdapter` without modifying coordinator or API pipelines.
- **Liskov Substitution Principle (LSP)**: All database adapters derive from `IDatabaseAdapter` and are interchangeable across extraction and loading pipelines.
- **Interface Segregation Principle (ISP)**: Focused, minimal interfaces (`IDatabaseAdapter`, `ISchemaValidator`, `IMigrationObserver`, `ICancellationToken`).
- **Dependency Inversion Principle (DIP)**: `MigrationCoordinator` depends on high-level abstractions (`IDatabaseAdapter`, `ISchemaValidator`, `IMigrationObserver`), instantiated via `DatabaseAdapterFactory`.

```
                    ┌──────────────────────────────────────────────┐
                    │      Browser UI (Dark Slate / Segoe UI)      │
                    └──────────────────────┬───────────────────────┘
                                           │ HTTP REST / SSE Stream
                                           ▼
                    ┌──────────────────────────────────────────────┐
                    │        FastAPI Application Server            │
                    │        (127.0.0.1:8000 / main.py)            │
                    └──────────────────────┬───────────────────────┘
                                           │
                                           ▼
┌─────────────────────────────────────────────────────────────────────────────────┐
│                              MigrationCoordinator                               │
│  - Background worker thread execution                                           │
│  - Cooperative ICancellationToken checks                                        │
└───────┬──────────────────────────┬───────────────────────────────┬──────────────┘
        │                          │                               │
        ▼                          ▼                               ▼
┌──────────────────┐    ┌─────────────────────┐       ┌────────────────────────┐
│ ISchemaValidator │    │ IDatabaseAdapter    │       │   IMigrationObserver   │
│ - Type Matrix    │    │ Factory             │       │   (TelemetryHub)       │
│ - Truncation Diff│    └──────────┬──────────┘       └───────────┬────────────┘
└──────────────────┘               │                              │
                    ┌──────────────┼──────────────┐               ▼
                    ▼              ▼              ▼     ┌──────────────────────┐
             ┌────────────┐ ┌─────────────┐ ┌─────────┐ │  SSE Broadcast Queue │
             │ PostgreSQL │ │ SQL Server  │ │ SQLite  │ │  (Real-Time Browser │
             │ Adapter    │ │ Adapter     │ │ Adapter │ │   Progress / Logs)   │
             └────────────┘ └─────────────┘ └─────────┘ └──────────────────────┘
                    │                             │
                    ▼                             ▼
        ┌───────────────────────┐     ┌───────────────────────┐
        │  ChunkedDataExtractor │ ──► │    BatchDataLoader    │
        │  (Server Cursors)     │     │  (Atomic Transactions)│
        └───────────────────────┘     └───────────────────────┘
```

---

## Key Features

1. **Cross-Engine Support**:
   - **PostgreSQL**: Native `psycopg2` driver with server-side named cursors within explicit transaction blocks.
   - **Microsoft SQL Server**: Native `pyodbc` driver with `ODBC Driver 17 for SQL Server`, `fast_executemany=True`, and automatic `IDENTITY_INSERT` management.
   - **SQLite**: Local disk and in-memory testing modes (`:memory:`), foreign key pragma toggles, and offline portability.
2. **Chunked Streaming Pipeline**:
   - Configurable chunk size (default: 5,000–10,000 records).
   - Server-side cursor buffering prevents client-side RAM exhaustion.
   - Atomic chunk-by-chunk transactions: failing chunks rollback cleanly without corrupting target database state.
   - Real-time cooperative cancellation: user can halt migrations instantly via `/api/cancel`.
3. **Automated Schema Diff & Truncation Matrix**:
   - Detects missing target columns.
   - Compares length/precision constraints (e.g., `VARCHAR(50)` $\to$ `VARCHAR(20)` flagged as potential data loss).
   - Type compatibility classification across 9 canonical families.
4. **Telemetry & Real-Time Monitoring**:
   - Event-driven SSE stream broadcasting migrated rows, instantaneous speed (rows/sec), elapsed time, estimated completion time (ETA), and log events.
   - Thread-to-async non-blocking queue bridge.

---

## Zero-Credential Persistence Security Guarantee

Security of sensitive database credentials is guaranteed by core architectural constraints:

1. **Volatile Memory Only**: Credentials (`host`, `port`, `username`, `password`) exist exclusively in volatile Python process RAM during active sessions.
2. **Pydantic `SecretStr` Encapsulation**: Passwords are typed as `SecretStr`. Standard `.model_dump_json()`, `str()`, and `repr()` calls automatically mask values as `***`.
3. **No Disk Persistence**:
   - Never written to configuration files, dotfiles (`.env`, `.credentials`), or temporary disk caches.
   - SQLite cache databases and local configurations never store sensitive connection parameters.
4. **Sanitized Logs and Tracebacks**:
   - Log handlers mask passwords in database URLs (`postgresql://user:***@host:5432/db`).
   - Exception tracebacks and failure messages redact secrets before surfacing to logs or API responses.
5. **Audited Guarantee**: Verified by automated forensic test suite (`tests/test_security.py`) that scans filesystem, memory dumps, and logs for canary tokens.

---

## Dual Execution Modes

### Mode 1: Local FastAPI Web Service

Ideal for local development, workstations, and network-accessible server environments.

1. **Install Dependencies**:
   ```powershell
   pip install -r requirements.txt
   ```
2. **Run Server Entrypoint**:
   ```powershell
   python src/main.py
   ```
3. **Automatic Browser Launch**:
   The launcher discovers an available TCP port (starting at 8000), starts Uvicorn, and automatically opens your default browser at:
   ```
   http://127.0.0.1:8000
   ```
   *To disable browser auto-launch (e.g., in CI or headless environments), set `NO_BROWSER=1`:*
   ```powershell
   $env:NO_BROWSER="1"; python src/main.py
   ```

### Mode 2: Standalone Portable Executable

Generates a standalone single-file Windows executable (`dist/db-data-migrator.exe`) bundling Python, FastAPI, Uvicorn, SQLAlchemy drivers, and UI assets.

1. **Verify Build Prerequisites (Dry Run)**:
   ```powershell
   python build_exe.py --dry-run
   ```
   Validates entrypoint, static assets, and prints the formulated PyInstaller command.

2. **Compile Standalone Executable**:
   ```powershell
   python build_exe.py --build
   ```
   Produces:
   ```
   dist/db-data-migrator.exe
   ```

3. **Run Executable**:
   Double-click `dist\db-data-migrator.exe` or execute from PowerShell:
   ```powershell
   .\dist\db-data-migrator.exe
   ```
   Launches the internal web server and opens the browser interface without requiring any local Python installation.

---

## API Endpoints Reference

All endpoints return standard JSON responses and operate over HTTP REST or Server-Sent Events (SSE).

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/api/connect` | Test connection to a database with volatile credentials |
| `POST` | `/api/tables` | Retrieve list of user tables in the specified schema |
| `POST` | `/api/schema` | Inspect table metadata (columns, data types, primary keys) |
| `POST` | `/api/validate` | Compare source and target schemas for type/truncation compatibility |
| `POST` | `/api/migrate` | Initiate asynchronous background data migration pipeline |
| `POST` | `/api/cancel` | Trigger immediate cooperative cancellation of active migration |
| `GET`  | `/api/status` | Query current coordinator execution state and metrics |
| `GET`  | `/api/stream` | Stream realtime migration progress logs and row counts |
| `GET`  | `/api/telemetry/sse` | SSE stream emitting `progress`, `log`, `completed`, `error` |

### Key API Examples

#### 1. Test Connection (`POST /api/connect`)
```json
{
  "engine_type": "postgresql",
  "host": "localhost",
  "port": 5432,
  "database": "analytics",
  "username": "migrator",
  "password": "secret_password"
}
```
**Response**:
```json
{
  "success": true,
  "latency_ms": 14.2,
  "message": "Connection established successfully.",
  "engine_type": "postgresql"
}
```

#### 2. Validate Schema (`POST /api/validate`)
```json
{
  "source": {
    "engine_type": "postgresql",
    "host": "localhost",
    "database": "source_db",
    "username": "user",
    "password": "pwd"
  },
  "target": {
    "engine_type": "sqlserver",
    "host": "localhost",
    "database": "target_db",
    "username": "sa",
    "password": "pwd"
  },
  "table_name": "orders"
}
```
**Response**:
```json
{
  "is_compatible": true,
  "has_warnings": true,
  "blocking_errors": [],
  "warnings": [
    "Column 'order_notes': Source length VARCHAR(255) exceeds target VARCHAR(100). Potential truncation."
  ],
  "column_diffs": [
    {
      "source_column": "order_id",
      "target_column": "order_id",
      "source_type": "BIGINT",
      "target_type": "BIGINT",
      "status": "EXACT_MATCH"
    }
  ]
}
```

#### 3. Trigger Migration (`POST /api/migrate`)
```json
{
  "source": { ... },
  "target": { ... },
  "config": {
    "source_table": "customers",
    "target_table": "customers",
    "chunk_size": 10000,
    "truncate_target_first": false
  }
}
```
**Response**:
```json
{
  "task_id": "mig_a1b2c3d4",
  "status": "RUNNING",
  "message": "Migration started in background."
}
```

---

## Schema Validation & Canonical Type Matrix

The validator maps native database types into 9 canonical type families:

| Canonical Family | PostgreSQL Types | SQL Server Types | SQLite Types |
|------------------|------------------|------------------|--------------|
| `INTEGER` | SMALLINT, INTEGER, BIGINT | TINYINT, SMALLINT, INT, BIGINT | INTEGER |
| `FLOAT` | REAL, DOUBLE PRECISION | FLOAT, REAL | REAL, FLOAT |
| `DECIMAL` | NUMERIC, DECIMAL | DECIMAL, NUMERIC, MONEY | NUMERIC, DECIMAL |
| `STRING` | VARCHAR, CHAR, TEXT | VARCHAR, NVARCHAR, CHAR, NCHAR, TEXT | TEXT, VARCHAR |
| `DATETIME` | TIMESTAMP, TIMESTAMPTZ, DATE | DATETIME, DATETIME2, DATE | TEXT, DATETIME |
| `BOOLEAN` | BOOLEAN | BIT | INTEGER, BOOLEAN |
| `BINARY` | BYTEA | VARBINARY, BINARY, IMAGE | BLOB |
| `UUID` | UUID | UNIQUEIDENTIFIER | TEXT |
| `JSON` | JSON, JSONB | NVARCHAR(MAX), JSON | TEXT |

---

## Code Layout

```
db-data-migrator/
├── requirements.txt            # Dependency definitions
├── build_exe.py                # Standalone PyInstaller build script (--dry-run, --build)
├── README.md                   # Technical documentation and architecture guide
├── .flake8                     # Flake8 style and line-length rules (79 cols)
├── mypy.ini                    # Mypy strict type-checking configuration
├── src/
│   ├── __init__.py
│   ├── main.py                 # Application launcher (port scan, auto-browser, uvicorn)
│   ├── core/
│   │   ├── __init__.py
│   │   ├── interfaces.py       # SOLID contracts (IDatabaseAdapter, ISchemaValidator)
│   │   ├── models.py           # Pydantic models (ConnectionParams, TableSchema)
│   │   ├── validator.py        # SchemaValidator and Type Compatibility Matrix
│   │   └── coordinator.py      # MigrationCoordinator with background threading & cancel
│   ├── adapters/
│   │   ├── __init__.py
│   │   ├── base.py             # BaseDatabaseAdapter (SQLAlchemy reflection, pools)
│   │   ├── factory.py          # DatabaseAdapterFactory
│   │   ├── postgres.py         # PostgreSQLAdapter (named server cursors)
│   │   ├── sqlserver.py        # SQLServerAdapter (fast_executemany, identity)
│   │   └── sqlite.py           # SQLiteAdapter (local memory and disk operations)
│   ├── migration/
│   │   ├── __init__.py
│   │   ├── extractor.py        # ChunkedDataExtractor (server-side stream cursors)
│   │   └── loader.py           # BatchDataLoader (atomic chunk bulk insertions)
│   ├── api/
│   │   ├── __init__.py
│   │   ├── routes.py           # REST endpoints (/api/connect, /api/migrate, etc.)
│   │   └── sse.py              # Server-Sent Events telemetry queue broadcaster
│   └── web/                    # Telemetry Dark Slate Web UI assets
│       ├── index.html          # Single Page Application
│       ├── css/style.css       # Dark Slate styling (#0F172A, Segoe UI)
│       └── js/
│           ├── app.js          # Tab routing, connection management, forms
│           ├── schema_diff.js  # Interactive schema diff viewer
│           └── monitor.js      # Live SSE monitor, throughput metrics, logs
└── tests/
    ├── conftest.py             # Synthetic SQLite database fixtures
    ├── test_adapters.py        # Unit tests for PG, MSSQL, SQLite adapters
    ├── test_validator.py       # Unit tests for schema validation matrix
    ├── test_extractor_loader.py# Streaming and bulk insertion tests
    ├── test_api.py             # REST API and SSE endpoint tests
    ├── test_security.py        # Zero credential persistence & masking audit
    ├── test_build_exe.py       # PyInstaller build script tests
    └── test_synthetic_25k.py   # 25,000-row streaming & RAM stability benchmark
```

---

## Verification & Quality Auditing

The codebase enforces zero-defect quality and security gates:

### 1. Test Suite Execution
Run the full automated test suite:
```powershell
python -m pytest tests/
```

### 2. Flake8 Linting
Verify code style adherence (max line length: 79 chars, E203/W503 ignored):
```powershell
python -m flake8 src/ tests/ build_exe.py
```

### 3. Mypy Static Type Checking
Perform static type verification:
```powershell
python -m mypy src/ build_exe.py
```

### 4. Dependency Security Audit
Verify zero vulnerable packages via `pip-audit`:
```powershell
python -m pip_audit -r requirements.txt
```

---

## Author & Credits

Created by **Tomas Alejandro Gomez Restrepo**.

---

## Contributing & Security

- Contributions are welcome! Please read [CONTRIBUTING.md](CONTRIBUTING.md) before opening a Pull Request.
- To report security vulnerabilities privately, please follow [SECURITY.md](SECURITY.md).

---

## License
This project is licensed under the **[MIT License](LICENSE)**.
