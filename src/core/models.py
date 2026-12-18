"""Pydantic V2 models for DB Data Migrator with volatile persistence."""
from enum import Enum
from typing import Any, Dict, List, Optional
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    field_serializer,
    model_validator,
)


class DatabaseEngineType(str, Enum):
    """Supported database engine types."""
    POSTGRESQL = "postgresql"
    SQLSERVER = "sqlserver"
    SQLITE = "sqlite"


class ConnectionParams(BaseModel):
    """Database connection parameters kept strictly in volatile memory.

    Password is protected via SecretStr and masked to '***' in JSON.
    Accepts both `engine` and `engine_type` interchangeably.
    """
    model_config = ConfigDict(extra="ignore")

    engine_type: Optional[DatabaseEngineType] = None
    engine: Optional[str] = None
    host: Optional[str] = None
    port: Optional[int] = None
    database: str
    username: Optional[str] = None
    password: Optional[SecretStr] = None
    schema_name: Optional[str] = None
    driver: Optional[str] = None
    extra_params: Dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="before")
    @classmethod
    def normalize_engine_and_params(cls, data: Any) -> Any:
        """Harmonize engine and engine_type attributes."""
        if isinstance(data, dict):
            engine_val = data.get("engine") or data.get("engine_type")
            if engine_val is not None:
                if isinstance(engine_val, DatabaseEngineType):
                    data["engine_type"] = engine_val
                    data["engine"] = engine_val.value
                else:
                    str_val = str(engine_val).strip()
                    data["engine"] = str_val.lower()
                    try:
                        data["engine_type"] = DatabaseEngineType(
                            str_val.lower()
                        )
                    except ValueError:
                        data["engine_type"] = None

            if data.get("extra_params") is None:
                data["extra_params"] = {}
        return data

    @field_serializer("password", when_used="json")
    def serialize_password(self, v: Optional[SecretStr]) -> Optional[str]:
        """Serialize password as '***' to prevent credential leakage."""
        return "***" if v is not None else None

    def get_raw_password(self) -> Optional[str]:
        """Extract raw password string strictly for transient driver URLs."""
        if self.password is None:
            return None
        return self.password.get_secret_value()

    def get_engine_name(self) -> str:
        """Return the normalized lowercase string engine name."""
        if self.engine_type is not None:
            return self.engine_type.value
        return (self.engine or "").lower()


class ColumnMeta(BaseModel):
    """Metadata describing a single table column."""
    name: str
    data_type: str
    raw_type: str = ""
    is_nullable: bool = True
    is_primary_key: bool = False
    length: Optional[int] = None
    max_length: Optional[int] = None
    precision: Optional[int] = None
    scale: Optional[int] = None
    default: Optional[str] = None

    @model_validator(mode="before")
    @classmethod
    def sync_length_attributes(cls, data: Any) -> Any:
        """Keep length and max_length attributes synchronized."""
        if isinstance(data, dict):
            length = data.get("length")
            max_length = data.get("max_length")
            if length is not None and max_length is None:
                data["max_length"] = length
            elif max_length is not None and length is None:
                data["length"] = max_length
        return data


class TableSchema(BaseModel):
    """Complete structural schema metadata for a database table."""
    table_name: str
    schema_name: Optional[str] = None
    columns: List[ColumnMeta] = Field(default_factory=list)
    primary_keys: List[str] = Field(default_factory=list)
    estimated_row_count: Optional[int] = None

    def get_column(self, name: str) -> Optional[ColumnMeta]:
        """Case-insensitive column lookup by name."""
        name_lower = name.lower()
        for col in self.columns:
            if col.name.lower() == name_lower:
                return col
        return None


class DiffStatus(str, Enum):
    """Comparison status between source and target columns."""
    MATCH = "MATCH"
    COMPATIBLE = "COMPATIBLE"
    WARNING_TRUNCATION = "WARNING_TRUNCATION"
    INCOMPATIBLE = "INCOMPATIBLE"
    MISSING_IN_TARGET = "MISSING_IN_TARGET"
    MISSING_IN_SOURCE = "MISSING_IN_SOURCE"


class ColumnDiff(BaseModel):
    """Detailed diff comparison for a specific column pair."""
    source_name: Optional[str] = None
    target_name: Optional[str] = None
    source_type: Optional[str] = None
    target_type: Optional[str] = None
    status: DiffStatus
    risk_level: str  # NONE, LOW, MEDIUM, HIGH, BLOCKING
    message: str


class ValidationReport(BaseModel):
    """Pre-migration schema validation report summarizing compatibility."""
    source_table: str
    target_table: str
    diffs: List[ColumnDiff] = Field(default_factory=list)
    is_valid: bool
    has_warnings: bool
    has_blocking_errors: bool
    summary: str
    total_columns_source: int
    total_columns_target: int
    matched_columns: int


class MigrationConfig(BaseModel):
    """Complete specification for a migration pipeline run."""
    source_connection: ConnectionParams
    target_connection: ConnectionParams
    source_table: Optional[str] = None
    target_table: str
    custom_query: Optional[str] = None
    date_column: Optional[str] = None
    date_from: Optional[str] = None
    date_to: Optional[str] = None
    column_mapping: Dict[str, str] = Field(default_factory=dict)
    chunk_size: int = 10000
    truncate_target: bool = False
    stop_on_error: bool = True
    conflict_strategy: str = "append"  # "append", "upsert", "ignore"
    conflict_columns: List[str] = Field(default_factory=list)


class MigrationProgressEvent(BaseModel):
    """Real-time progress telemetry event broadcasted to observers."""
    migration_id: str
    status: str  # STARTING, RUNNING, COMPLETED, CANCELLED, FAILED
    current_chunk: int = 0
    rows_migrated: int = 0
    total_rows: Optional[int] = None
    percentage: float = 0.0
    rows_per_second: float = 0.0
    elapsed_seconds: float = 0.0
    estimated_remaining_seconds: Optional[float] = None
    log_message: Optional[str] = None
    log_level: str = "INFO"
    timestamp: str
