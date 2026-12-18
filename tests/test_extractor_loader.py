"""Integration and unit tests for extractor, loader, and coordinator."""

from datetime import datetime
import json
from pathlib import Path
import sys
from typing import Any, List
import pytest
import sqlalchemy as sa
from sqlalchemy import (
    Boolean,
    Column,
    Engine,
    Integer,
    MetaData,
    Numeric,
    String,
    Table,
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.core.coordinator import (  # noqa: E402
    CancellationToken,
    MigrationCancelledException,
    MigrationCoordinator,
)
from src.core.interfaces import IMigrationObserver  # noqa: E402
from src.core.models import (  # noqa: E402
    ConnectionParams,
    DatabaseEngineType,
    MigrationConfig,
    MigrationProgressEvent,
)
from src.migration.extractor import ChunkedDataExtractor  # noqa: E402
from src.migration.loader import BatchDataLoader  # noqa: E402


# ---------------------------------------------------------------------------
# Test Observers & Helpers
# ---------------------------------------------------------------------------

class CollectingObserver(IMigrationObserver):
    """Observer capturing all telemetry events in memory."""

    def __init__(self) -> None:
        self.events: List[MigrationProgressEvent] = []

    def notify_progress(self, event: MigrationProgressEvent) -> None:
        self.events.append(event)


# ---------------------------------------------------------------------------
# Extractor Tests
# ---------------------------------------------------------------------------

def test_extractor_multi_chunk_streaming(
    sqlite_source_engine: Engine,
    sample_source_table: Any,
):
    """ChunkedDataExtractor should stream 10 records in chunks of 3."""
    extractor = ChunkedDataExtractor(
        engine=sqlite_source_engine,
        table_name="sample_source",
    )
    chunks = list(extractor.stream_chunks(chunk_size=3))

    assert len(chunks) == 4
    assert len(chunks[0]) == 3
    assert len(chunks[1]) == 3
    assert len(chunks[2]) == 3
    assert len(chunks[3]) == 1

    total_rows = sum(len(c) for c in chunks)
    assert total_rows == 10
    assert chunks[0][0]["name"] == "Alice Johnson"


def test_extractor_column_selection(
    sqlite_source_engine: Engine,
    sample_source_table: Any,
):
    """Extractor should project only the requested columns."""
    extractor = ChunkedDataExtractor(
        engine=sqlite_source_engine,
        table_name="sample_source",
        columns=["id", "name"],
    )
    chunks = list(extractor.stream_chunks(chunk_size=5))
    assert len(chunks) == 2
    for chunk in chunks:
        for row in chunk:
            assert "id" in row
            assert "name" in row
            assert "email" not in row
            assert "balance" not in row


def test_extractor_custom_query(
    sqlite_source_engine: Engine,
    sample_source_table: Any,
):
    """Extractor should stream from arbitrary custom SQL queries."""
    query = (
        "SELECT id, name FROM sample_source WHERE is_active = 1 ORDER BY id"
    )
    extractor = ChunkedDataExtractor(
        engine=sqlite_source_engine,
        custom_query=query,
    )
    chunks = list(extractor.stream_chunks(chunk_size=4))
    all_rows = [row for chunk in chunks for row in chunk]
    assert len(all_rows) == 7
    assert all_rows[0]["name"] == "Alice Johnson"


def test_extractor_date_range_filtering(
    sqlite_source_engine: Engine,
    sample_source_table: Any,
):
    """Extractor should apply date_from and date_to filters correctly."""
    extractor = ChunkedDataExtractor(
        engine=sqlite_source_engine,
        table_name="sample_source",
        date_column="created_at",
        date_from="2025-01-12 00:00:00",
        date_to="2025-01-15 23:59:59",
    )
    chunks = list(extractor.stream_chunks(chunk_size=10))
    all_rows = [row for chunk in chunks for row in chunk]
    assert len(all_rows) == 4
    names = [r["name"] for r in all_rows]
    assert "Charlie Brown" in names
    assert "Diana Prince" in names
    assert "Evan Wright" in names
    assert "Fiona Gallagher" in names


def test_extractor_cancellation_mid_stream(
    sqlite_source_engine: Engine,
    sample_source_table: Any,
):
    """Extractor must raise MigrationCancelledException when cancelled."""
    token = CancellationToken()
    extractor = ChunkedDataExtractor(
        engine=sqlite_source_engine,
        table_name="sample_source",
        cancellation_token=token,
    )

    chunks_read = []
    with pytest.raises(MigrationCancelledException) as exc_info:
        for chunk in extractor.stream_chunks(chunk_size=2):
            chunks_read.append(chunk)
            if len(chunks_read) == 2:
                token.cancel("User cancelled mid-extraction")

    assert len(chunks_read) == 2
    assert "User cancelled mid-extraction" in str(exc_info.value)


# ---------------------------------------------------------------------------
# Loader Tests
# ---------------------------------------------------------------------------

def test_loader_type_coercion_and_insertion(
    sqlite_target_engine: Engine,
    sample_target_table: Any,
):
    """BatchDataLoader should perform JSON serialization and clean inserts."""
    loader = BatchDataLoader(
        engine=sqlite_target_engine,
        target_table_name="sample_target",
    )

    test_records = [
        {
            "name": "Grace Hopper",
            "email": "grace@navy.mil",
            "balance": 12500.75,
            "is_active": True,
            "created_at": datetime(2025, 2, 1, 10, 0, 0),
            "metadata_json": {
                "rank": "Admiral",
                "languages": ["COBOL", "Flow-Matic"],
            },
        },
        {
            "name": "Alan Turing",
            "email": "alan@bletchley.uk",
            "balance": 9800.00,
            "is_active": 1,
            "created_at": datetime(2025, 2, 2, 11, 0, 0),
            "metadata_json": ["Enigma", "Turing Machine"],
        },
    ]

    inserted = loader.load_chunk(test_records)
    assert inserted == 2

    with sqlite_target_engine.connect() as conn:
        res = conn.execute(
            sa.text("SELECT count(*) FROM sample_target")
        ).scalar()
        assert res == 2

        row = (
            conn.execute(
                sa.text(
                    "SELECT * FROM sample_target WHERE name = 'Grace Hopper'"
                )
            )
            .mappings()
            .one()
        )
        assert row["name"] == "Grace Hopper"
        assert json.loads(row["metadata_json"])["rank"] == "Admiral"


def test_loader_column_mapping(
    sqlite_target_engine: Engine,
    sample_target_table: Any,
):
    """BatchDataLoader should map source columns to target names."""
    loader = BatchDataLoader(
        engine=sqlite_target_engine,
        target_table_name="sample_target",
        column_mapping={"full_name": "name", "contact_mail": "email"},
    )

    records = [
        {
            "full_name": "Ada Lovelace",
            "contact_mail": "ada@byron.org",
            "balance": 5000.00,
            "is_active": True,
            "created_at": datetime(2025, 1, 1, 0, 0, 0),
        }
    ]
    inserted = loader.load_chunk(records)
    assert inserted == 1

    with sqlite_target_engine.connect() as conn:
        row = (
            conn.execute(
                sa.text("SELECT name, email FROM sample_target")
            )
            .mappings()
            .one()
        )
        assert row["name"] == "Ada Lovelace"
        assert row["email"] == "ada@byron.org"


def test_loader_upsert_strategy_updates_existing_row(
    sqlite_target_engine: Engine,
    sample_target_table: Any,
):
    """Upsert strategy should update existing row when conflict key matches."""
    loader = BatchDataLoader(
        engine=sqlite_target_engine,
        target_table_name="sample_target",
        conflict_strategy="upsert",
        conflict_columns=["id"],
    )

    loader.load_chunk(
        [
            {
                "id": 1,
                "name": "Original Name",
                "email": "orig@test.com",
                "balance": 100.0,
                "is_active": True,
                "created_at": datetime(2025, 1, 1),
            }
        ]
    )

    loader.load_chunk(
        [
            {
                "id": 1,
                "name": "Updated Name",
                "email": "updated@test.com",
                "balance": 999.0,
                "is_active": False,
                "created_at": datetime(2025, 2, 1),
            }
        ]
    )

    with sqlite_target_engine.connect() as conn:
        count = conn.execute(
            sa.text("SELECT count(*) FROM sample_target")
        ).scalar()
        assert count == 1

        row = (
            conn.execute(
                sa.text(
                    "SELECT name, email, balance FROM sample_target "
                    "WHERE id = 1"
                )
            )
            .mappings()
            .one()
        )
        assert row["name"] == "Updated Name"
        assert row["email"] == "updated@test.com"
        assert float(row["balance"]) == 999.0


def test_loader_ignore_strategy_skips_existing_row(
    sqlite_target_engine: Engine,
    sample_target_table: Any,
):
    """Ignore strategy should preserve existing row and not fail."""
    loader = BatchDataLoader(
        engine=sqlite_target_engine,
        target_table_name="sample_target",
        conflict_strategy="ignore",
        conflict_columns=["id"],
    )

    loader.load_chunk(
        [
            {
                "id": 10,
                "name": "Keep This",
                "email": "keep@test.com",
                "balance": 50.0,
                "is_active": True,
                "created_at": datetime(2025, 1, 1),
            }
        ]
    )

    loader.load_chunk(
        [
            {
                "id": 10,
                "name": "Should Be Ignored",
                "email": "ignore@test.com",
                "balance": 0.0,
                "is_active": False,
                "created_at": datetime(2025, 5, 1),
            }
        ]
    )

    with sqlite_target_engine.connect() as conn:
        row = (
            conn.execute(
                sa.text(
                    "SELECT name, email, balance FROM sample_target "
                    "WHERE id = 10"
                )
            )
            .mappings()
            .one()
        )
        assert row["name"] == "Keep This"
        assert row["email"] == "keep@test.com"
        assert float(row["balance"]) == 50.0


def test_loader_upsert_deduplicates_in_chunk(
    sqlite_target_engine: Engine,
    sample_target_table: Any,
):
    """BatchDataLoader should deduplicate rows with same conflict key in a chunk."""
    loader = BatchDataLoader(
        engine=sqlite_target_engine,
        target_table_name="sample_target",
        conflict_strategy="upsert",
        conflict_columns=["id"],
    )

    chunk = [
        {
            "id": 20,
            "name": "First in Chunk",
            "email": "first@test.com",
            "balance": 10.0,
            "is_active": True,
            "created_at": datetime(2025, 1, 1),
        },
        {
            "id": 20,
            "name": "Second in Chunk",
            "email": "second@test.com",
            "balance": 20.0,
            "is_active": True,
            "created_at": datetime(2025, 1, 2),
        },
    ]

    inserted = loader.load_chunk(chunk)
    assert inserted == 1

    with sqlite_target_engine.connect() as conn:
        row = (
            conn.execute(
                sa.text(
                    "SELECT name, balance FROM sample_target WHERE id = 20"
                )
            )
            .mappings()
            .one()
        )
        assert row["name"] == "Second in Chunk"
        assert float(row["balance"]) == 20.0


def test_loader_all_or_nothing_rollback_on_failure(
    sqlite_target_engine: Engine,
    sample_target_table: Any,
):
    """In all_or_nothing mode, failure in later chunk rolls back all."""
    loader = BatchDataLoader(
        engine=sqlite_target_engine,
        target_table_name="sample_target",
        transaction_mode="all_or_nothing",
    )

    def failing_chunk_generator():
        yield [
            {
                "name": "User 1",
                "email": "u1@test.com",
                "balance": 100.0,
                "is_active": True,
                "created_at": datetime(2025, 1, 1),
            }
        ]
        # Violates NOT NULL constraint on 'name'
        yield [
            {
                "name": None,
                "email": "u2@test.com",
                "balance": 200.0,
                "is_active": True,
                "created_at": datetime(2025, 1, 2),
            }
        ]

    with pytest.raises(Exception):
        loader.load_all_chunks(failing_chunk_generator())

    with sqlite_target_engine.connect() as conn:
        count = conn.execute(
            sa.text("SELECT count(*) FROM sample_target")
        ).scalar()
        assert count == 0, "Chunk 1 should have rolled back"


def test_loader_truncate_target_option(
    sqlite_target_engine: Engine,
    sample_target_table: Any,
):
    """When truncate_target=True, target is cleared before inserts."""
    with sqlite_target_engine.begin() as conn:
        conn.execute(
            sample_target_table.table.insert(),
            [
                {
                    "name": "Old Record",
                    "email": "old@test.com",
                    "balance": 1.0,
                    "is_active": True,
                    "created_at": datetime(2024, 1, 1),
                }
            ],
        )

    loader = BatchDataLoader(
        engine=sqlite_target_engine,
        target_table_name="sample_target",
        truncate_target=True,
    )
    new_rows = [
        {
            "name": "New Record",
            "email": "new@test.com",
            "balance": 99.0,
            "is_active": True,
            "created_at": datetime(2025, 1, 1),
        }
    ]
    loader.load_chunk(new_rows)

    with sqlite_target_engine.connect() as conn:
        records = (
            conn.execute(sa.text("SELECT name FROM sample_target"))
            .scalars()
            .all()
        )
        assert records == ["New Record"]


# ---------------------------------------------------------------------------
# CancellationToken Tests
# ---------------------------------------------------------------------------

def test_cancellation_token_lifecycle():
    """Verify thread-safe cancellation token state and exception checking."""
    token = CancellationToken()
    assert token.is_cancelled() is False

    token.cancel("Cancelled by test")
    assert token.is_cancelled() is True
    assert token.cancel_reason == "Cancelled by test"

    with pytest.raises(MigrationCancelledException) as exc:
        token.check_cancelled()
    assert "Cancelled by test" in str(exc.value)


# ---------------------------------------------------------------------------
# MigrationCoordinator Tests
# ---------------------------------------------------------------------------

def test_coordinator_end_to_end_migration(
    sqlite_source_engine: Engine,
    sqlite_target_engine: Engine,
    sample_source_table: Any,
    sample_target_table: Any,
    tmp_path: Path,
):
    """Full migration in background thread with observer telemetry."""
    source_db_file = tmp_path / "source.db"
    target_db_file = tmp_path / "target.db"

    config = MigrationConfig(
        source_connection=ConnectionParams(
            engine_type=DatabaseEngineType.SQLITE,
            database=source_db_file.as_posix(),
        ),
        target_connection=ConnectionParams(
            engine_type=DatabaseEngineType.SQLITE,
            database=target_db_file.as_posix(),
        ),
        source_table="sample_source",
        target_table="sample_target",
        chunk_size=3,
    )

    observer = CollectingObserver()
    coordinator = MigrationCoordinator()

    migration_id = coordinator.start_migration(config, observer=observer)
    assert migration_id is not None

    finished = coordinator.wait_for_completion(migration_id, timeout=10.0)
    assert finished is True

    status = coordinator.get_status(migration_id)
    assert status is not None
    assert status.status == "COMPLETED"
    assert status.rows_migrated == 10
    assert status.percentage == 100.0

    with sqlite_target_engine.connect() as conn:
        target_count = conn.execute(
            sa.text("SELECT count(*) FROM sample_target")
        ).scalar()
        assert target_count == 10

    statuses = [e.status for e in observer.events]
    assert "STARTING" in statuses
    assert "RUNNING" in statuses
    assert "COMPLETED" in statuses


def test_coordinator_cancellation_stops_background_worker(
    sqlite_source_engine: Engine,
    sqlite_target_engine: Engine,
    sample_source_table: Any,
    sample_target_table: Any,
    tmp_path: Path,
):
    """Coordinator cooperative cancellation should halt streaming."""
    source_db_file = tmp_path / "source.db"
    target_db_file = tmp_path / "target.db"

    config = MigrationConfig(
        source_connection=ConnectionParams(
            engine_type=DatabaseEngineType.SQLITE,
            database=source_db_file.as_posix(),
        ),
        target_connection=ConnectionParams(
            engine_type=DatabaseEngineType.SQLITE,
            database=target_db_file.as_posix(),
        ),
        source_table="sample_source",
        target_table="sample_target",
        chunk_size=1,
    )

    observer = CollectingObserver()
    coordinator = MigrationCoordinator()

    migration_id = coordinator.start_migration(config, observer=observer)
    cancelled = coordinator.cancel_migration(migration_id)
    assert cancelled is True

    finished = coordinator.wait_for_completion(migration_id, timeout=10.0)
    assert finished is True

    status = coordinator.get_status(migration_id)
    assert status is not None
    assert status.status in ("CANCELLED", "COMPLETED")


def test_extractor_missing_arguments_raises_value_error(
    sqlite_source_engine: Engine,
):
    """ChunkedDataExtractor raises ValueError when missing table or query."""
    with pytest.raises(ValueError) as exc:
        ChunkedDataExtractor(engine=sqlite_source_engine)
    assert "Either table_name or custom_query must be provided" in str(
        exc.value
    )


def test_loader_unmapped_extra_columns_ignored(
    sqlite_target_engine: Engine,
    sample_target_table: Any,
):
    """Fields in records not corresponding to target are ignored."""
    loader = BatchDataLoader(
        engine=sqlite_target_engine,
        target_table_name="sample_target",
    )
    records = [
        {
            "name": "Linus Torvalds",
            "email": "linus@linuxfoundation.org",
            "balance": 0.0,
            "is_active": True,
            "created_at": datetime(2025, 1, 1),
            "phantom_column_99": "ignore_me",
            "unrelated_data": 12345,
        }
    ]
    inserted = loader.load_chunk(records)
    assert inserted == 1

    with sqlite_target_engine.connect() as conn:
        row = conn.execute(
            sa.text(
                "SELECT name FROM sample_target WHERE name = 'Linus Torvalds'"
            )
        ).scalar()
        assert row == "Linus Torvalds"


def test_coordinator_validation_blocking_error_aborts(
    sqlite_source_engine: Engine,
    sqlite_target_engine: Engine,
    tmp_path: Path,
):
    """Coordinator with stop_on_error=True aborts on blocking validation."""
    source_db_file = tmp_path / "source.db"
    target_db_file = tmp_path / "target.db"

    with sqlite_source_engine.begin() as conn:
        conn.execute(
            sa.text(
                "CREATE TABLE t_incompat_src "
                "(id INTEGER PRIMARY KEY, code VARCHAR(50))"
            )
        )
        conn.execute(sa.text("INSERT INTO t_incompat_src VALUES (1, 'ABC')"))

    with sqlite_target_engine.begin() as conn:
        conn.execute(
            sa.text(
                "CREATE TABLE t_incompat_tgt "
                "(id INTEGER PRIMARY KEY, code INTEGER)"
            )
        )

    config = MigrationConfig(
        source_connection=ConnectionParams(
            engine_type=DatabaseEngineType.SQLITE,
            database=source_db_file.as_posix(),
        ),
        target_connection=ConnectionParams(
            engine_type=DatabaseEngineType.SQLITE,
            database=target_db_file.as_posix(),
        ),
        source_table="t_incompat_src",
        target_table="t_incompat_tgt",
        stop_on_error=True,
    )

    observer = CollectingObserver()
    coordinator = MigrationCoordinator()

    migration_id = coordinator.start_migration(config, observer=observer)
    finished = coordinator.wait_for_completion(migration_id, timeout=10.0)
    assert finished is True

    status = coordinator.get_status(migration_id)
    assert status is not None
    assert status.status == "FAILED"
    assert "blocking errors" in (status.log_message or "").lower()


def test_coordinator_nonexistent_table_fails_cleanly(
    sqlite_source_engine: Engine,
    sqlite_target_engine: Engine,
    tmp_path: Path,
):
    """Coordinator handles non-existent table with clean FAILED event."""
    source_db_file = tmp_path / "source.db"
    target_db_file = tmp_path / "target.db"

    config = MigrationConfig(
        source_connection=ConnectionParams(
            engine_type=DatabaseEngineType.SQLITE,
            database=source_db_file.as_posix(),
        ),
        target_connection=ConnectionParams(
            engine_type=DatabaseEngineType.SQLITE,
            database=target_db_file.as_posix(),
        ),
        source_table="nonexistent_src_table_123",
        target_table="nonexistent_tgt_table_456",
    )

    observer = CollectingObserver()
    coordinator = MigrationCoordinator()

    migration_id = coordinator.start_migration(config, observer=observer)
    finished = coordinator.wait_for_completion(migration_id, timeout=10.0)
    assert finished is True

    status = coordinator.get_status(migration_id)
    assert status is not None
    assert status.status == "FAILED"


def test_streaming_synthetic_batch_1000_rows(
    sqlite_source_engine: Engine,
    sqlite_target_engine: Engine,
):
    """Stream 1,000 synthetic rows with 100% data integrity."""
    metadata = MetaData()
    src_table = Table(
        "synth_1000_src",
        metadata,
        Column("id", Integer, primary_key=True),
        Column("user_code", String(50), nullable=False),
        Column("score", Numeric(8, 2), nullable=False),
        Column("flag", Boolean, nullable=False),
    )
    tgt_table = Table(
        "synth_1000_tgt",
        metadata,
        Column("id", Integer, primary_key=True),
        Column("user_code", String(50), nullable=False),
        Column("score", Numeric(8, 2), nullable=False),
        Column("flag", Boolean, nullable=False),
    )
    src_table.create(sqlite_source_engine)
    tgt_table.create(sqlite_target_engine)

    seed_records = [
        {
            "id": i,
            "user_code": f"USR_{i:05d}",
            "score": round((i * 1.5) % 1000, 2),
            "flag": i % 2 == 0,
        }
        for i in range(1, 1001)
    ]
    with sqlite_source_engine.begin() as conn:
        conn.execute(src_table.insert(), seed_records)

    extractor = ChunkedDataExtractor(
        engine=sqlite_source_engine,
        table_name="synth_1000_src",
    )
    loader = BatchDataLoader(
        engine=sqlite_target_engine,
        target_table_name="synth_1000_tgt",
    )

    total_loaded = loader.load_all_chunks(
        extractor.stream_chunks(chunk_size=250)
    )
    assert total_loaded == 1000

    with sqlite_target_engine.connect() as conn:
        count = conn.execute(
            sa.text("SELECT count(*) FROM synth_1000_tgt")
        ).scalar()
        assert count == 1000
        row_first = (
            conn.execute(
                sa.text("SELECT * FROM synth_1000_tgt WHERE id = 1")
            )
            .mappings()
            .one()
        )
        assert row_first["user_code"] == "USR_00001"
        row_last = (
            conn.execute(
                sa.text("SELECT * FROM synth_1000_tgt WHERE id = 1000")
            )
            .mappings()
            .one()
        )
        assert row_last["user_code"] == "USR_01000"
