"""SOLID interface contracts and abstract protocols for DB Data Migrator."""
from abc import ABC, abstractmethod
from typing import Any, Dict, Iterator, List, Optional
from src.core.models import (
    MigrationConfig,
    MigrationProgressEvent,
    TableSchema,
    ValidationReport,
)


class IDatabaseAdapter(ABC):
    """Interface for database adapters handling connection and execution."""

    def __init__(
        self,
        params: Optional[Any] = None,
        *args: Any,
        **kwargs: Any,
    ) -> None:
        """Initialize adapter with connection parameters."""
        pass

    @abstractmethod
    def test_connection(self) -> Dict[str, Any]:
        """Test database connection, measure latency in ms, return status.

        Returns:
            Dict with 'success' (bool), 'latency_ms' (float), 'message' (str).
        """
        pass

    @abstractmethod
    def get_tables(self, schema_name: Optional[str] = None) -> List[str]:
        """Return list of table names in the specified or default schema."""
        pass

    @abstractmethod
    def get_table_schema(
        self,
        table_name: str,
        schema_name: Optional[str] = None,
    ) -> TableSchema:
        """Inspect and return structural schema for the given table."""
        pass

    @abstractmethod
    def get_row_count(
        self,
        table_name: str,
        schema_name: Optional[str] = None,
        filter_query: Optional[str] = None,
    ) -> int:
        """Return the count of rows matching an optional filter expression."""
        pass

    @abstractmethod
    def stream_query(
        self,
        query: str,
        chunk_size: int = 10000,
    ) -> Iterator[List[Dict[str, Any]]]:
        """Stream query results in batches using server-side cursors."""
        pass

    @abstractmethod
    def bulk_insert(
        self,
        table_name: str,
        rows: List[Dict[str, Any]],
        schema_name: Optional[str] = None,
    ) -> int:
        """Atomically insert batch into target table, returning count."""
        pass

    @abstractmethod
    def close(self) -> None:
        """Dispose connection engine and release pool resources."""
        pass


class ISchemaValidator(ABC):
    """Interface for evaluating schema compatibility and truncation risks."""

    @abstractmethod
    def validate(
        self,
        source_schema: TableSchema,
        target_schema: TableSchema,
        column_mapping: Optional[Dict[str, str]] = None,
    ) -> ValidationReport:
        """Compare schemas and generate a structured validation report."""
        pass


class IMigrationObserver(ABC):
    """Interface for observing migration progress events."""

    @abstractmethod
    def notify_progress(self, event: MigrationProgressEvent) -> None:
        """Receive and forward a migration telemetry event."""
        pass


class ICancellationToken(ABC):
    """Interface for cooperative cancellation of ongoing operations."""

    @abstractmethod
    def is_cancelled(self) -> bool:
        """Return True if cancellation has been requested."""
        pass

    @abstractmethod
    def cancel(self) -> None:
        """Request cancellation."""
        pass


class IMigrationCoordinator(ABC):
    """Interface for orchestrating the data migration lifecycle."""

    @abstractmethod
    def start_migration(
        self,
        config: MigrationConfig,
        observer: Optional[IMigrationObserver] = None,
    ) -> str:
        """Initiate background migration and return unique migration_id."""
        pass

    @abstractmethod
    def cancel_migration(self, migration_id: str) -> bool:
        """Signal cooperative cancellation for the specified migration job."""
        pass
