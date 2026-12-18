"""Migration coordinator orchestrating background extraction and telemetry."""

from datetime import datetime, timezone
import threading
import time
from typing import Any, Dict, List, Optional
import uuid

from src.adapters.factory import DatabaseAdapterFactory
from src.core.interfaces import (
    ICancellationToken,
    IDatabaseAdapter,
    IMigrationCoordinator,
    IMigrationObserver,
)
from src.core.models import (
    MigrationConfig,
    MigrationProgressEvent,
)
from src.core.validator import SchemaValidator


class MigrationCancelledException(Exception):
    """Raised when an active migration pipeline is cancelled cooperatively."""
    pass


class CancellationToken(ICancellationToken):
    """Thread-safe cooperative cancellation token using threading.Event."""

    def __init__(self) -> None:
        self._event = threading.Event()
        self._reason: Optional[str] = None
        self._requested_at: Optional[datetime] = None

    def cancel(self, reason: str = "Cancellation requested by user") -> None:
        """Signal cancellation to all cooperating tasks."""
        if not self._event.is_set():
            self._reason = reason
            self._requested_at = datetime.now(timezone.utc)
            self._event.set()

    def request_cancel(
        self, reason: str = "Cancellation requested by user"
    ) -> None:
        """Alias for cancel() for compatibility with survey designs."""
        self.cancel(reason=reason)

    def is_cancelled(self) -> bool:
        """Return True if cancellation has been signaled."""
        return self._event.is_set()

    @property
    def cancel_reason(self) -> str:
        """Return the descriptive cancellation reason."""
        return self._reason or "Operation cancelled"

    def check_cancelled(self) -> None:
        """Raise MigrationCancelledException if cancellation is set."""
        if self._event.is_set():
            raise MigrationCancelledException(self.cancel_reason)


class MigrationCoordinator(IMigrationCoordinator):
    """Coordinates streaming migration lifecycle and background telemetry."""

    def __init__(
        self,
        adapter_factory: Optional[Any] = None,
        validator: Optional[SchemaValidator] = None,
    ) -> None:
        self.adapter_factory = adapter_factory or DatabaseAdapterFactory
        self.validator = validator or SchemaValidator()
        self._active_jobs: Dict[str, Dict[str, Any]] = {}
        self._statuses: Dict[str, MigrationProgressEvent] = {}
        self._lock = threading.Lock()

    def start_migration(
        self,
        config: MigrationConfig,
        observer: Optional[IMigrationObserver] = None,
    ) -> str:
        """Start migration in a dedicated background worker thread."""
        migration_id = str(uuid.uuid4())
        token = CancellationToken()

        now_iso = datetime.now(timezone.utc).isoformat()
        initial_event = MigrationProgressEvent(
            migration_id=migration_id,
            status="STARTING",
            current_chunk=0,
            rows_migrated=0,
            total_rows=None,
            percentage=0.0,
            rows_per_second=0.0,
            elapsed_seconds=0.0,
            estimated_remaining_seconds=None,
            log_message="Migration job initialized.",
            log_level="INFO",
            timestamp=now_iso,
        )

        with self._lock:
            self._statuses[migration_id] = initial_event

        worker_thread = threading.Thread(
            target=self._run_migration_worker,
            args=(migration_id, config, token, observer),
            name=f"migration-worker-{migration_id[:8]}",
            daemon=True,
        )

        with self._lock:
            self._active_jobs[migration_id] = {
                "thread": worker_thread,
                "token": token,
                "config": config,
                "start_time": time.perf_counter(),
            }

        worker_thread.start()
        return migration_id

    def cancel_migration(self, migration_id: str) -> bool:
        """Signal cooperative cancellation for active migration job."""
        with self._lock:
            job = self._active_jobs.get(migration_id)
            if job is None:
                return False
            token: CancellationToken = job["token"]
            token.cancel("User cancelled migration")
            return True

    def get_status(
        self, migration_id: str
    ) -> Optional[MigrationProgressEvent]:
        """Return latest progress event for specified migration job."""
        with self._lock:
            return self._statuses.get(migration_id)

    def get_active_migrations(self) -> List[str]:
        """Return list of active migration job IDs."""
        with self._lock:
            return [
                m_id
                for m_id, job in self._active_jobs.items()
                if job["thread"].is_alive()
            ]

    def wait_for_completion(
        self,
        migration_id: str,
        timeout: Optional[float] = None,
    ) -> bool:
        """Block until the specified migration worker thread finishes."""
        with self._lock:
            job = self._active_jobs.get(migration_id)
            if job is None:
                return True
            thread: threading.Thread = job["thread"]

        thread.join(timeout=timeout)
        return not thread.is_alive()

    def _notify(
        self,
        event: MigrationProgressEvent,
        observer: Optional[IMigrationObserver],
    ) -> None:
        """Store status and dispatch event to observer."""
        with self._lock:
            self._statuses[event.migration_id] = event
        if observer:
            try:
                observer.notify_progress(event)
            except Exception:
                pass

    def _run_migration_worker(
        self,
        migration_id: str,
        config: MigrationConfig,
        token: CancellationToken,
        observer: Optional[IMigrationObserver],
    ) -> None:
        """Background execution worker for data migration pipeline."""
        from src.migration.extractor import ChunkedDataExtractor
        from src.migration.loader import BatchDataLoader

        start_time = time.perf_counter()
        source_adapter: Optional[IDatabaseAdapter] = None
        target_adapter: Optional[IDatabaseAdapter] = None

        try:
            self._notify(
                MigrationProgressEvent(
                    migration_id=migration_id,
                    status="STARTING",
                    log_message="Connecting to source and target databases...",
                    timestamp=datetime.now(timezone.utc).isoformat(),
                ),
                observer,
            )

            token.check_cancelled()

            # Instantiate adapters
            source_adapter = self.adapter_factory.create(
                config.source_connection
            )
            target_adapter = self.adapter_factory.create(
                config.target_connection
            )

            # Pre-migration schema validation if source_table is specified
            if config.source_table and not config.custom_query:
                src_schema = source_adapter.get_table_schema(
                    config.source_table,
                    schema_name=config.source_connection.schema_name,
                )
                tgt_schema = target_adapter.get_table_schema(
                    config.target_table,
                    schema_name=config.target_connection.schema_name,
                )
                report = self.validator.validate(
                    src_schema,
                    tgt_schema,
                    column_mapping=config.column_mapping,
                )
                if config.stop_on_error and report.has_blocking_errors:
                    raise ValueError(
                        "Schema validation failed with blocking errors: "
                        f"{report.summary}"
                    )

            token.check_cancelled()

            # Determine total row count
            total_rows: Optional[int] = None
            if config.source_table and not config.custom_query:
                try:
                    total_rows = source_adapter.get_row_count(
                        config.source_table,
                        schema_name=config.source_connection.schema_name,
                    )
                except Exception:
                    total_rows = None

            # Initialize Extractor
            source_engine = getattr(source_adapter, "engine", None)
            if source_engine is None:
                raise AttributeError(
                    "Source adapter does not expose SQLAlchemy engine"
                )

            extractor = ChunkedDataExtractor(
                engine=source_engine,
                table_name=config.source_table,
                custom_query=config.custom_query,
                date_column=config.date_column,
                date_from=config.date_from,
                date_to=config.date_to,
                cancellation_token=token,
                schema_name=config.source_connection.schema_name,
            )

            # Initialize Loader
            target_engine = getattr(target_adapter, "engine", None)
            if target_engine is None:
                raise AttributeError(
                    "Target adapter does not expose SQLAlchemy engine"
                )

            loader = BatchDataLoader(
                engine=target_engine,
                target_table_name=config.target_table,
                schema_name=config.target_connection.schema_name,
                column_mapping=config.column_mapping,
                cancellation_token=token,
                truncate_target=config.truncate_target,
                conflict_strategy=getattr(
                    config, "conflict_strategy", "append"
                ),
                conflict_columns=getattr(config, "conflict_columns", []),
            )

            # Stream and load records
            rows_migrated = 0
            current_chunk = 0

            self._notify(
                MigrationProgressEvent(
                    migration_id=migration_id,
                    status="RUNNING",
                    current_chunk=0,
                    rows_migrated=0,
                    total_rows=total_rows,
                    percentage=0.0,
                    log_message="Extraction and batch insertion running...",
                    timestamp=datetime.now(timezone.utc).isoformat(),
                ),
                observer,
            )

            for chunk_data in extractor.stream_chunks(
                chunk_size=config.chunk_size
            ):
                token.check_cancelled()

                inserted_in_chunk = loader.load_chunk(chunk_data)
                rows_migrated += inserted_in_chunk
                current_chunk += 1

                elapsed = round(time.perf_counter() - start_time, 2)
                rps = (
                    round(rows_migrated / elapsed, 2)
                    if elapsed > 0
                    else 0.0
                )
                pct = (
                    round((rows_migrated / total_rows) * 100, 2)
                    if (total_rows and total_rows > 0)
                    else 0.0
                )
                remaining_sec = (
                    round((total_rows - rows_migrated) / rps, 2)
                    if (total_rows and total_rows > rows_migrated and rps > 0)
                    else 0.0
                )

                chunk_msg = (
                    f"Migrated chunk #{current_chunk} ({inserted_in_chunk} "
                    f"rows). Total: {rows_migrated}."
                )
                self._notify(
                    MigrationProgressEvent(
                        migration_id=migration_id,
                        status="RUNNING",
                        current_chunk=current_chunk,
                        rows_migrated=rows_migrated,
                        total_rows=total_rows,
                        percentage=min(pct, 100.0),
                        rows_per_second=rps,
                        elapsed_seconds=elapsed,
                        estimated_remaining_seconds=remaining_sec,
                        log_message=chunk_msg,
                        timestamp=datetime.now(timezone.utc).isoformat(),
                    ),
                    observer,
                )

            # Final COMPLETED event
            final_elapsed = round(time.perf_counter() - start_time, 2)
            final_rps = (
                round(rows_migrated / final_elapsed, 2)
                if final_elapsed > 0
                else 0.0
            )
            complete_msg = (
                f"Migration completed successfully. Migrated {rows_migrated} "
                f"rows in {final_elapsed}s."
            )
            self._notify(
                MigrationProgressEvent(
                    migration_id=migration_id,
                    status="COMPLETED",
                    current_chunk=current_chunk,
                    rows_migrated=rows_migrated,
                    total_rows=total_rows or rows_migrated,
                    percentage=100.0,
                    rows_per_second=final_rps,
                    elapsed_seconds=final_elapsed,
                    estimated_remaining_seconds=0.0,
                    log_message=complete_msg,
                    timestamp=datetime.now(timezone.utc).isoformat(),
                ),
                observer,
            )

        except MigrationCancelledException as exc:
            elapsed = round(time.perf_counter() - start_time, 2)
            self._notify(
                MigrationProgressEvent(
                    migration_id=migration_id,
                    status="CANCELLED",
                    elapsed_seconds=elapsed,
                    log_message=f"Migration cancelled: {str(exc)}",
                    log_level="WARNING",
                    timestamp=datetime.now(timezone.utc).isoformat(),
                ),
                observer,
            )

        except Exception as exc:
            elapsed = round(time.perf_counter() - start_time, 2)
            self._notify(
                MigrationProgressEvent(
                    migration_id=migration_id,
                    status="FAILED",
                    elapsed_seconds=elapsed,
                    log_message=f"Migration failed: {str(exc)}",
                    log_level="ERROR",
                    timestamp=datetime.now(timezone.utc).isoformat(),
                ),
                observer,
            )

        finally:
            if source_adapter:
                try:
                    source_adapter.close()
                except Exception:
                    pass
            if target_adapter:
                try:
                    target_adapter.close()
                except Exception:
                    pass
            with self._lock:
                self._active_jobs.pop(migration_id, None)
