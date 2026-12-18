# E2E Test Infra: db-data-migrator

## Test Philosophy
- **Requirement-Driven & Opaque-Box**: Tests are derived directly from user requirements (`ORIGINAL_REQUEST.md`) and architectural contracts (`PROJECT.md`).
- **Zero External Dependencies**: Uses synthetic SQLite in-memory and temporary file databases to model and simulate cross-database behavior, reflection, schema diffing, and streaming migrations up to 25,000 rows without requiring external live database servers.
- **Methodology**: Systematic 4-tier testing hierarchy:
  - **Tier 1 — Feature Coverage**: Equivalence class happy-path tests across all core features and interfaces.
  - **Tier 2 — Boundary & Corner Cases**: Edge cases (empty tables, maximum length strings, nullability mismatches, boundary types, cancellation races).
  - **Tier 3 — Cross-Feature Combinations**: Pairwise and multi-module interaction testing (e.g. Adapter + Validator, Extractor + BatchLoader + Observer, API + SSE).
  - **Tier 4 — Real-World Application Scenarios**: High-volume end-to-end migration workloads (25,000 rows streaming with memory stability profiling, zero credential persistence audit).

## Feature Inventory & Test Coverage Matrix
| # | Feature | Requirement | Tier 1 (Min 5) | Tier 2 (Min 5) | Tier 3 (Pairwise) | Test Module |
|---|---------|-------------|:--------------:|:--------------:|:-----------------:|-------------|
| 1 | Core SOLID Contracts & Interfaces | R1 | 5 | 5 | ✓ | `tests/test_adapters.py` |
| 2 | Volatile In-Memory Models & SecretStr | R1 | 5 | 5 | ✓ | `tests/test_security.py` |
| 3 | Base Adapter & Reflection Engine | R1 | 5 | 5 | ✓ | `tests/test_adapters.py` |
| 4 | SQLite Adapter | R1 | 5 | 5 | ✓ | `tests/test_adapters.py` |
| 5 | PostgreSQL Adapter Dialect & Server Cursors | R1, R3 | 5 | 5 | ✓ | `tests/test_adapters.py` |
| 6 | SQL Server Adapter Dialect & Fast Executemany | R1, R3 | 5 | 5 | ✓ | `tests/test_adapters.py` |
| 7 | Database Adapter Factory | R1 | 5 | 5 | ✓ | `tests/test_adapters.py` |
| 8 | Canonical Type Classification Matrix | R2 | 5 | 5 | ✓ | `tests/test_validator.py` |
| 9 | Truncation & Structural Risk Diff Engine | R2 | 5 | 5 | ✓ | `tests/test_validator.py` |
| 10 | Chunked Data Extractor (Server Cursors) | R3 | 5 | 5 | ✓ | `tests/test_extractor_loader.py` |
| 11 | Batch Data Loader (Atomic Transactions) | R3 | 5 | 5 | ✓ | `tests/test_extractor_loader.py` |
| 12 | Migration Coordinator & Cancellation Token | R3 | 5 | 5 | ✓ | `tests/test_extractor_loader.py` |
| 13 | FastAPI Endpoints (/api/connect, /tables, etc.)| R4 | 5 | 5 | ✓ | `tests/test_api.py` |
| 14 | SSE Telemetry Hub & Streaming Events | R5 | 5 | 5 | ✓ | `tests/test_api.py` |
| 15 | Zero-Persistence Security & Credential Masking | R1, R6 | 5 | 5 | ✓ | `tests/test_security.py` |
| 16 | 25,000-Row SQLite Benchmark & RAM Stability | R6 | N/A | N/A | N/A | `tests/test_synthetic_25k.py` |

## Test Architecture & Layout
- **Test Runner**: `pytest`
- **Invocation Command**: `pytest tests/ -v`
- **Pass/Fail Semantics**: 100% test pass (exit code 0), zero regressions, zero test flakiness.

```
tests/
├── __init__.py
├── conftest.py                  # Pytest fixtures: synthetic SQLite DBs, schemas, generators
├── test_adapters.py             # IDatabaseAdapter, Base, SQLite, PG, MSSQL URL & reflection tests
├── test_validator.py            # Canonical TypeMatrix, length/precision truncation, diff reports
├── test_extractor_loader.py     # Chunked extraction, batch loading, atomic transactions, cancellation
├── test_synthetic_25k.py        # 25,000-row synthetic SQLite streaming benchmark & psutil RSS audit
├── test_api.py                  # FastAPI route endpoints, validation payloads, SSE telemetry stream
└── test_security.py             # SecretStr masking, zero credential persistence on disk/env/logs
```

## Real-World Application Scenarios (Tier 4)
| # | Scenario | Features Exercised | Complexity | Target Benchmark |
|---|----------|--------------------|------------|------------------|
| 1 | 25,000-Row High-Volume Streaming Transfer | Extractor + Loader + Coordinator + SQLite | High | 25k records transferred, 100% data integrity, Peak RSS delta < 35 MB |
| 2 | Mid-Flight Migration Cancellation & Rollback | Extractor + Loader + CancellationToken | High | Interruption at chunk 2; uncommitted chunk clean rollback, no partial locks |
| 3 | Cross-Database Type Coercion & Truncation Alert | Validator + Adapter + Models | Medium | Coercion of JSON to string, boolean to int, precision warning generation |
| 4 | End-to-End API Workflow with Live SSE Monitoring | FastAPI + SSE + Coordinator + TelemetryHub | High | POST /api/connect -> /api/schema -> /api/validate -> /api/migrate -> GET /api/telemetry/sse |
| 5 | Zero-Credential Persistence Forensics | Models + Adapters + API + Disk/Env Audit | High | Scans memory objects, logs, temp directory, and process env for raw secret leakage |

## Coverage Thresholds
- **Tier 1 (Feature Coverage)**: >= 5 tests per major feature area (total >= 75 tests)
- **Tier 2 (Boundary & Corner)**: >= 5 tests per major feature area (total >= 75 tests)
- **Tier 3 (Cross-Feature Combinations)**: >= 20 integration tests verifying module interactions
- **Tier 4 (Real-World Application Scenarios)**: >= 5 end-to-end benchmark and workflow scenarios
- **Total Test Count Goal**: >= 175 tests across all test modules
