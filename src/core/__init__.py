"""Core interfaces, data models, and protocols."""
from src.core.interfaces import (
    ICancellationToken,
    IDatabaseAdapter,
    IMigrationCoordinator,
    IMigrationObserver,
    ISchemaValidator,
)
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

__all__ = [
    "IDatabaseAdapter",
    "ISchemaValidator",
    "IMigrationObserver",
    "IMigrationCoordinator",
    "ICancellationToken",
    "DatabaseEngineType",
    "ConnectionParams",
    "ColumnMeta",
    "TableSchema",
    "DiffStatus",
    "ColumnDiff",
    "ValidationReport",
    "MigrationConfig",
    "MigrationProgressEvent",
]
