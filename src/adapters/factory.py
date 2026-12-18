"""Database adapter factory providing extensible adapter registration."""
from typing import Any, Dict, Type, Union
from src.adapters.postgres import PostgreSQLAdapter
from src.adapters.sqlite import SQLiteAdapter
from src.adapters.sqlserver import SQLServerAdapter
from src.core.interfaces import IDatabaseAdapter
from src.core.models import ConnectionParams, DatabaseEngineType


class DatabaseAdapterFactory:
    """Factory for creating and registering engine-specific adapters."""

    _registry: Dict[str, Any] = {}

    @classmethod
    def register(
        cls,
        engine_type: Union[DatabaseEngineType, str],
        adapter_cls: Type[IDatabaseAdapter],
    ) -> None:
        """Register an adapter class for the specified database engine."""
        if isinstance(engine_type, DatabaseEngineType):
            key = engine_type.value.lower()
        else:
            key = str(engine_type).strip().lower()
        cls._registry[key] = adapter_cls

    @classmethod
    def create_adapter(cls, params: ConnectionParams) -> IDatabaseAdapter:
        """Instantiate and return adapter for the given parameters."""
        engine_key = params.get_engine_name()
        adapter_cls = cls._registry.get(engine_key)
        if adapter_cls is None:
            raise ValueError(
                f"Unsupported database engine type: {engine_key}"
            )
        return adapter_cls(params)

    @classmethod
    def create(cls, params: ConnectionParams) -> IDatabaseAdapter:
        """Alias for create_adapter for convenient factory instantiation."""
        return cls.create_adapter(params)


# Register default concrete engine adapters
DatabaseAdapterFactory.register(DatabaseEngineType.SQLITE, SQLiteAdapter)
DatabaseAdapterFactory.register("sqlite", SQLiteAdapter)

DatabaseAdapterFactory.register(
    DatabaseEngineType.POSTGRESQL,
    PostgreSQLAdapter,
)
DatabaseAdapterFactory.register("postgresql", PostgreSQLAdapter)
DatabaseAdapterFactory.register("postgres", PostgreSQLAdapter)

DatabaseAdapterFactory.register(
    DatabaseEngineType.SQLSERVER,
    SQLServerAdapter,
)
DatabaseAdapterFactory.register("sqlserver", SQLServerAdapter)
DatabaseAdapterFactory.register("mssql", SQLServerAdapter)
