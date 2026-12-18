"""Base database adapter implementing SQLAlchemy 2.0 lifecycle logic."""
from datetime import date, datetime
import time
from typing import Any, Dict, Iterator, List, Optional
from sqlalchemy import MetaData, Table, create_engine, inspect, text
from sqlalchemy.engine import Engine, URL
from src.core.interfaces import IDatabaseAdapter
from src.core.models import ColumnMeta, ConnectionParams, TableSchema


class BaseDatabaseAdapter(IDatabaseAdapter):
    """Abstract base adapter managing engines, reflection, and transactions."""

    def __init__(self, params: ConnectionParams) -> None:
        self.params: ConnectionParams = params
        self._engine: Optional[Engine] = None

    @property
    def engine(self) -> Engine:
        """Expose the active SQLAlchemy engine property."""
        return self._get_engine()

    def _build_connection_url(self) -> URL:
        """Construct dialect-specific SQLAlchemy URL."""
        raise NotImplementedError(
            "Subclasses must implement _build_connection_url()"
        )

    def _create_engine(self) -> Engine:
        """Instantiate SQLAlchemy engine with default options."""
        url = self._build_connection_url()
        return create_engine(url, pool_pre_ping=True)

    def _get_engine(self) -> Engine:
        """Lazily initialize and return the SQLAlchemy engine."""
        if self._engine is None:
            self._engine = self._create_engine()
        return self._engine

    def get_connection_url(self, masked: bool = True) -> str:
        """Return the connection URL, masking passwords if masked=True."""
        url = self._build_connection_url()
        return url.render_as_string(hide_password=masked)

    def get_connection_url_masked(self) -> str:
        """Return the connection URL with sensitive credentials masked."""
        return self.get_connection_url(masked=True)

    def test_connection(self) -> Dict[str, Any]:
        """Test database connection, measure latency in ms, return status."""
        t0 = time.perf_counter()
        try:
            with self._get_engine().connect() as conn:
                conn.execute(text("SELECT 1"))
            latency_ms = round((time.perf_counter() - t0) * 1000, 2)
            return {
                "success": True,
                "latency_ms": latency_ms,
                "message": "Connection successful",
            }
        except Exception as exc:
            latency_ms = round((time.perf_counter() - t0) * 1000, 2)
            return {
                "success": False,
                "latency_ms": latency_ms,
                "message": str(exc),
            }

    def get_tables(self, schema_name: Optional[str] = None) -> List[str]:
        """Return list of table names in specified or configured schema."""
        engine = self._get_engine()
        inspector = inspect(engine)
        schema = schema_name or self.params.schema_name
        return sorted(inspector.get_table_names(schema=schema))

    def get_table_schema(
        self,
        table_name: str,
        schema_name: Optional[str] = None,
    ) -> TableSchema:
        """Inspect and return structural schema for table."""
        engine = self._get_engine()
        inspector = inspect(engine)
        schema = schema_name or self.params.schema_name

        pk_constraint = inspector.get_pk_constraint(table_name, schema=schema)
        pk_columns = set(pk_constraint.get("constrained_columns") or [])

        raw_columns = inspector.get_columns(table_name, schema=schema)
        columns_meta: List[ColumnMeta] = []

        for col in raw_columns:
            col_type = col.get("type")
            raw_type = str(col_type)
            data_type = col_type.__class__.__name__
            length = getattr(col_type, "length", None)
            precision = getattr(col_type, "precision", None)
            scale = getattr(col_type, "scale", None)
            default_val = col.get("default")
            default_str = str(default_val) if default_val is not None else None

            is_pk = (
                col.get("name") in pk_columns
                or bool(col.get("primary_key", 0))
            )

            columns_meta.append(
                ColumnMeta(
                    name=col["name"],
                    data_type=data_type,
                    raw_type=raw_type,
                    is_nullable=bool(col.get("nullable", True)),
                    is_primary_key=is_pk,
                    length=length,
                    max_length=length,
                    precision=precision,
                    scale=scale,
                    default=default_str,
                )
            )

        ordered_pks = [c.name for c in columns_meta if c.is_primary_key]
        if not ordered_pks and pk_columns:
            ordered_pks = list(pk_columns)

        est_rows = None
        try:
            est_rows = self.get_row_count(table_name, schema_name=schema)
        except Exception:
            pass

        return TableSchema(
            table_name=table_name,
            schema_name=schema,
            columns=columns_meta,
            primary_keys=ordered_pks,
            estimated_row_count=est_rows,
        )

    def get_row_count(
        self,
        table_name: str,
        schema_name: Optional[str] = None,
        filter_query: Optional[str] = None,
    ) -> int:
        """Return total row count matching an optional filter expression."""
        engine = self._get_engine()
        preparer = engine.dialect.identifier_preparer
        quoted_table = preparer.quote(table_name)
        schema = schema_name or self.params.schema_name

        if schema:
            full_target = f"{preparer.quote(schema)}.{quoted_table}"
        else:
            full_target = quoted_table

        query_str = f"SELECT COUNT(*) FROM {full_target}"
        if filter_query:
            clean_filter = filter_query.strip()
            if clean_filter.upper().startswith("WHERE "):
                clean_filter = clean_filter[6:].strip()
            if clean_filter:
                query_str = f"{query_str} WHERE {clean_filter}"

        with engine.connect() as conn:
            result = conn.execute(text(query_str)).scalar()
            return int(result or 0)

    def stream_query(
        self,
        query: str,
        chunk_size: int = 10000,
    ) -> Iterator[List[Dict[str, Any]]]:
        """Base implementation of chunked query streaming using yield_per."""
        with self._get_engine().connect() as conn:
            result = conn.execution_options(
                stream_results=True,
                yield_per=chunk_size,
            ).execute(text(query))
            mappings = result.mappings()
            while True:
                chunk = mappings.fetchmany(chunk_size)
                if not chunk:
                    break
                yield [dict(row) for row in chunk]

    def _sanitize_rows_for_insert(
        self,
        table: Table,
        rows: List[Dict[str, Any]],
    ) -> List[Dict[str, Any]]:
        """Normalize string timestamps into Python datetime/date objects."""
        dt_cols = set()
        date_cols = set()
        for col in table.columns:
            try:
                pt = getattr(col.type, "python_type", None)
                if pt is datetime:
                    dt_cols.add(col.name)
                elif pt is date:
                    date_cols.add(col.name)
            except (NotImplementedError, AttributeError):
                pass

        if not dt_cols and not date_cols:
            return rows

        sanitized: List[Dict[str, Any]] = []
        for row in rows:
            row_copy = dict(row)
            for col_name in dt_cols:
                val = row_copy.get(col_name)
                if isinstance(val, str):
                    try:
                        row_copy[col_name] = datetime.fromisoformat(val)
                    except (ValueError, TypeError):
                        pass
            for col_name in date_cols:
                val = row_copy.get(col_name)
                if isinstance(val, str):
                    try:
                        row_copy[col_name] = (
                            datetime.fromisoformat(val).date()
                        )
                    except (ValueError, TypeError):
                        pass
            sanitized.append(row_copy)
        return sanitized

    def bulk_insert(
        self,
        table_name: str,
        rows: List[Dict[str, Any]],
        schema_name: Optional[str] = None,
    ) -> int:
        """Base bulk insert using SQLAlchemy reflection in transaction."""
        if not rows:
            return 0
        engine = self._get_engine()
        schema = schema_name or self.params.schema_name
        metadata = MetaData()
        table = Table(
            table_name,
            metadata,
            autoload_with=engine,
            schema=schema,
        )
        prepared_rows = self._sanitize_rows_for_insert(table, rows)
        with engine.begin() as conn:
            conn.execute(table.insert(), prepared_rows)
        return len(rows)

    def close(self) -> None:
        """Dispose of the SQLAlchemy engine and pool resources."""
        if self._engine is not None:
            self._engine.dispose()
            self._engine = None
