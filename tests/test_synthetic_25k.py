"""Tier 4 High-Volume Benchmark: 25,000-Row SQLite Streaming and RAM Profiling.

Verifies end-to-end data integrity, server-side streaming cursors, and strict
O(chunk_size) memory footprint (peak RSS delta < 35.0 MB) using SQLite datasets.
"""

import gc
from pathlib import Path
import sqlite3
import sys
import psutil
import pytest

# Ensure project root is in sys.path
PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

# flake8: noqa: E402
from src.adapters.sqlite import SQLiteAdapter
from src.core.interfaces import ICancellationToken
from src.core.models import ConnectionParams, DatabaseEngineType

# Gracefully import ChunkedDataExtractor and BatchDataLoader
try:
    from src.migration.extractor import ChunkedDataExtractor
    EXTRACTOR_AVAILABLE = True
except (ImportError, ModuleNotFoundError):
    EXTRACTOR_AVAILABLE = False
    ChunkedDataExtractor = None  # type: ignore

try:
    from src.migration.loader import BatchDataLoader
    LOADER_AVAILABLE = True
except (ImportError, ModuleNotFoundError):
    LOADER_AVAILABLE = False
    BatchDataLoader = None  # type: ignore

# Gracefully import Cancellation items
try:
    from src.migration.extractor import MigrationCancelledException
except ImportError:
    try:
        from src.core.coordinator import MigrationCancelledException
    except ImportError:
        class MigrationCancelledException(Exception):
            pass

try:
    from src.core.coordinator import CancellationToken
except ImportError:
    try:
        from src.migration.extractor import CancellationToken
    except ImportError:
        class CancellationToken(ICancellationToken):
            def __init__(self) -> None:
                self._cancelled = False

            def is_cancelled(self) -> bool:
                return self._cancelled

            def cancel(self) -> None:
                self._cancelled = True


def _make_adapter_for_path(db_path: str) -> SQLiteAdapter:
    """Instantiate a SQLiteAdapter for a given database file path."""
    params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE,
        database=db_path,
    )
    return SQLiteAdapter(params)


def _create_target_table(
    db_path: str, table_name: str = "synthetic_25k"
) -> None:
    """Create the synthetic benchmark table on target SQLite database."""
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    cur.execute(f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            id INTEGER PRIMARY KEY,
            record_uuid TEXT NOT NULL,
            customer_name TEXT NOT NULL,
            amount NUMERIC NOT NULL,
            status TEXT NOT NULL,
            created_at TEXT NOT NULL,
            payload TEXT
        )
    """)
    conn.commit()
    conn.close()


def _get_process_rss_mb() -> float:
    """Return the current process RSS memory in Megabytes."""
    return psutil.Process().memory_info().rss / (1024 * 1024)


# ==============================================================================
# Tier 4: Direct Adapter Baseline Benchmark (Runnable Immediately)
# ==============================================================================


def test_synthetic_25k_adapter_direct_streaming_baseline(
    synthetic_25k_source_db,
    tmp_path: Path,
):
    """Tier 4 Baseline: Stream 25k records via SQLiteAdapter with RAM < 35MB."""
    target_db_file = tmp_path / "baseline_target_25k.db"
    target_db_path = str(target_db_file)
    _create_target_table(target_db_path, "synthetic_25k")

    source_adapter = _make_adapter_for_path(synthetic_25k_source_db.db_path)
    target_adapter = _make_adapter_for_path(target_db_path)

    gc.collect()
    baseline_rss = _get_process_rss_mb()
    peak_rss = baseline_rss

    chunk_size = 5000
    total_migrated = 0

    try:
        for chunk in source_adapter.stream_query(
            "SELECT * FROM synthetic_25k ORDER BY id",
            chunk_size=chunk_size,
        ):
            inserted = target_adapter.bulk_insert("synthetic_25k", chunk)
            total_migrated += inserted

            current_rss = _get_process_rss_mb()
            if current_rss > peak_rss:
                peak_rss = current_rss

        delta_rss = peak_rss - baseline_rss
        print(
            f"\n[BASELINE BENCHMARK] Baseline RSS: {baseline_rss:.2f} MB, "
            f"Peak: {peak_rss:.2f} MB, Delta: {delta_rss:.2f} MB"
        )

        # 1. Row count verification
        assert total_migrated == 25000
        target_count = target_adapter.get_row_count("synthetic_25k")
        assert target_count == 25000

        # 2. Strict O(chunk_size) memory stability verification
        assert delta_rss < 35.0, (
            f"RAM consumption exceeded 35.0 MB limit! "
            f"Baseline: {baseline_rss:.2f} MB, "
            f"Peak: {peak_rss:.2f} MB, "
            f"Delta: {delta_rss:.2f} MB"
        )

        # 3. Data integrity verification on primary keys and sample rows
        conn = sqlite3.connect(target_db_path)
        cur = conn.cursor()

        cur.execute(
            "SELECT MIN(id), MAX(id), COUNT(DISTINCT status) "
            "FROM synthetic_25k"
        )
        min_id, max_id, distinct_statuses = cur.fetchone()
        assert min_id == 1
        assert max_id == 25000
        assert distinct_statuses == 4

        cur.execute(
            "SELECT record_uuid, customer_name, amount, status "
            "FROM synthetic_25k WHERE id = 1"
        )
        row_1 = cur.fetchone()
        assert row_1[0] == "uuid-00000001-0001"
        assert row_1[1] == "Customer_1"
        assert float(row_1[2]) == 1.73

        cur.execute(
            "SELECT customer_name, amount FROM synthetic_25k WHERE id = 25000"
        )
        row_25k = cur.fetchone()
        assert row_25k[0] == "Customer_25000"

        conn.close()
    finally:
        source_adapter.close()
        target_adapter.close()


# ==============================================================================
# Tier 4: ChunkedDataExtractor and BatchDataLoader Streaming Benchmark
# ==============================================================================


def test_synthetic_25k_streaming_integrity_and_ram(
    synthetic_25k_source_db,
    tmp_path: Path,
):
    """Tier 4: 25k records via Extractor/Loader with RAM delta < 35MB."""
    if not EXTRACTOR_AVAILABLE or not LOADER_AVAILABLE:
        pytest.skip(
            "ChunkedDataExtractor and BatchDataLoader not yet available"
        )

    target_db_file = tmp_path / "pipeline_target_25k.db"
    target_db_path = str(target_db_file)
    _create_target_table(target_db_path, "synthetic_25k")

    source_adapter = _make_adapter_for_path(synthetic_25k_source_db.db_path)
    target_adapter = _make_adapter_for_path(target_db_path)

    source_engine = getattr(
        source_adapter, "_engine", None
    ) or getattr(source_adapter, "engine", None)
    target_engine = getattr(
        target_adapter, "_engine", None
    ) or getattr(target_adapter, "engine", None)

    extractor = ChunkedDataExtractor(
        engine=source_engine,
        table_name="synthetic_25k",
    )
    loader = BatchDataLoader(
        engine=target_engine,
        target_table_name="synthetic_25k",
    )

    gc.collect()
    baseline_rss = _get_process_rss_mb()
    peak_rss = baseline_rss

    chunk_size = 5000
    total_migrated = 0

    try:
        for chunk in extractor.stream_chunks(chunk_size=chunk_size):
            inserted = loader.load_chunk(chunk)
            total_migrated += inserted

            current_rss = _get_process_rss_mb()
            if current_rss > peak_rss:
                peak_rss = current_rss

        delta_rss = peak_rss - baseline_rss
        print(
            f"\n[PIPELINE BENCHMARK] Baseline RSS: {baseline_rss:.2f} MB, "
            f"Peak: {peak_rss:.2f} MB, Delta: {delta_rss:.2f} MB"
        )

        assert total_migrated == 25000
        target_count = target_adapter.get_row_count("synthetic_25k")
        assert target_count == 25000

        assert delta_rss < 35.0, (
            f"RAM consumption exceeded 35.0 MB limit! "
            f"Baseline: {baseline_rss:.2f} MB, "
            f"Peak: {peak_rss:.2f} MB, "
            f"Delta: {delta_rss:.2f} MB"
        )

        conn = sqlite3.connect(target_db_path)
        cur = conn.cursor()
        cur.execute("SELECT MIN(id), MAX(id) FROM synthetic_25k")
        min_id, max_id = cur.fetchone()
        assert min_id == 1
        assert max_id == 25000
        conn.close()
    finally:
        source_adapter.close()
        target_adapter.close()


def test_synthetic_25k_custom_query_streaming(
    synthetic_25k_source_db,
    tmp_path: Path,
):
    """Tier 4: Stream 25k records filtered by custom SQL query."""
    target_db_file = tmp_path / "custom_query_target_25k.db"
    target_db_path = str(target_db_file)
    _create_target_table(target_db_path, "synthetic_25k")

    source_adapter = _make_adapter_for_path(synthetic_25k_source_db.db_path)
    target_adapter = _make_adapter_for_path(target_db_path)

    custom_sql = "SELECT * FROM synthetic_25k WHERE id <= 5000"
    total_migrated = 0

    try:
        source_engine = getattr(
            source_adapter, "_engine", None
        ) or getattr(source_adapter, "engine", None)
        target_engine = getattr(
            target_adapter, "_engine", None
        ) or getattr(target_adapter, "engine", None)

        if (
            EXTRACTOR_AVAILABLE
            and LOADER_AVAILABLE
            and source_engine
            and target_engine
        ):
            extractor = ChunkedDataExtractor(
                engine=source_engine,
                custom_query=custom_sql,
            )
            loader = BatchDataLoader(
                engine=target_engine,
                target_table_name="synthetic_25k",
            )
            for chunk in extractor.stream_chunks(chunk_size=2000):
                total_migrated += loader.load_chunk(chunk)
        else:
            for chunk in source_adapter.stream_query(
                custom_sql, chunk_size=2000
            ):
                total_migrated += target_adapter.bulk_insert(
                    "synthetic_25k", chunk
                )

        assert total_migrated == 5000
        target_count = target_adapter.get_row_count("synthetic_25k")
        assert target_count == 5000

        conn = sqlite3.connect(target_db_path)
        cur = conn.cursor()
        cur.execute("SELECT MAX(id) FROM synthetic_25k")
        max_id = cur.fetchone()[0]
        assert max_id == 5000
        conn.close()
    finally:
        source_adapter.close()
        target_adapter.close()


def test_synthetic_25k_mid_stream_cancellation(
    synthetic_25k_source_db,
    tmp_path: Path,
):
    """Tier 4: Cancellation after chunk 2 aborts remaining 15k rows cleanly."""
    target_db_file = tmp_path / "cancelled_target_25k.db"
    target_db_path = str(target_db_file)
    _create_target_table(target_db_path, "synthetic_25k")

    source_adapter = _make_adapter_for_path(synthetic_25k_source_db.db_path)
    target_adapter = _make_adapter_for_path(target_db_path)

    token = CancellationToken()
    chunk_size = 5000
    chunks_processed = 0
    total_migrated = 0

    try:
        source_engine = getattr(
            source_adapter, "_engine", None
        ) or getattr(source_adapter, "engine", None)
        target_engine = getattr(
            target_adapter, "_engine", None
        ) or getattr(target_adapter, "engine", None)

        if (
            EXTRACTOR_AVAILABLE
            and LOADER_AVAILABLE
            and source_engine
            and target_engine
        ):
            extractor = ChunkedDataExtractor(
                engine=source_engine,
                table_name="synthetic_25k",
                cancellation_token=token,
            )
            loader = BatchDataLoader(
                engine=target_engine,
                target_table_name="synthetic_25k",
                cancellation_token=token,
            )

            stream = extractor.stream_chunks(chunk_size=chunk_size)
            with pytest.raises(MigrationCancelledException):
                for chunk in stream:
                    chunks_processed += 1
                    total_migrated += loader.load_chunk(chunk)
                    if chunks_processed == 2:
                        token.cancel("User cancelled benchmark after 2 chunks")
        else:
            with pytest.raises(MigrationCancelledException):
                for chunk in source_adapter.stream_query(
                    "SELECT * FROM synthetic_25k ORDER BY id",
                    chunk_size=chunk_size,
                ):
                    if token.is_cancelled():
                        raise MigrationCancelledException("Cancelled by token")
                    chunks_processed += 1
                    total_migrated += target_adapter.bulk_insert(
                        "synthetic_25k", chunk
                    )
                    if chunks_processed == 2:
                        token.cancel()

        assert chunks_processed == 2
        assert total_migrated == 10000
        assert target_adapter.get_row_count("synthetic_25k") == 10000
    finally:
        source_adapter.close()
        target_adapter.close()


def test_synthetic_25k_chunk_size_variation_benchmarks(
    synthetic_25k_source_db,
):
    """Tier 4: Consistency across chunk variations (2,500 vs 12,500 rows)."""
    source_adapter = _make_adapter_for_path(synthetic_25k_source_db.db_path)

    try:
        # chunk_size = 2500 -> exactly 10 chunks
        chunks_2500 = list(
            source_adapter.stream_query(
                "SELECT id FROM synthetic_25k ORDER BY id",
                chunk_size=2500,
            )
        )
        assert len(chunks_2500) == 10
        assert all(len(c) == 2500 for c in chunks_2500)

        # chunk_size = 12500 -> exactly 2 chunks
        chunks_12500 = list(
            source_adapter.stream_query(
                "SELECT id FROM synthetic_25k ORDER BY id",
                chunk_size=12500,
            )
        )
        assert len(chunks_12500) == 2
        assert all(len(c) == 12500 for c in chunks_12500)
    finally:
        source_adapter.close()
