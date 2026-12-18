"""SQLite database adapter for testing and offline migrations."""
from typing import Any, Dict, Iterator, List, Optional
from sqlalchemy import MetaData, Table, create_engine, text
from sqlalchemy.engine import Engine, URL
from sqlalchemy.pool import StaticPool
from src.adapters.base import BaseDatabaseAdapter


class SQLiteAdapter(BaseDatabaseAdapter):
    """Adapter for SQLite databases, supporting :memory: with StaticPool."""

    def _build_connection_url(self) -> URL:
        """Construct the SQLite connection URL."""
        db_path = (self.params.database or ":memory:").strip()
        normalized_path = db_path.replace("\\", "/")
        if normalized_path in (":memory:", ""):
            return URL.create("sqlite", database=":memory:")
        return URL.create("sqlite", database=normalized_path)

    def _create_engine(self) -> Engine:
        """Create SQLite engine using StaticPool for in-memory databases."""
        url = self._build_connection_url()
        is_memory = (self.params.database or "").strip() in (":memory:", "")
        if is_memory:
            return create_engine(
                url,
                poolclass=StaticPool,
                connect_args={"check_same_thread": False},
            )
        return create_engine(url, pool_pre_ping=True)

    def stream_query(
        self,
        query: str,
        chunk_size: int = 10000,
    ) -> Iterator[List[Dict[str, Any]]]:
        """Stream query rows in chunks using execution_options yield_per."""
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

    def bulk_insert(
        self,
        table_name: str,
        rows: List[Dict[str, Any]],
        schema_name: Optional[str] = None,
    ) -> int:
        """Insert records in bulk within an atomic transaction."""
        if not rows:
            return 0
        engine = self._get_engine()
        metadata = MetaData()
        table = Table(
            table_name,
            metadata,
            autoload_with=engine,
            schema=schema_name,
        )
        prepared_rows = self._sanitize_rows_for_insert(table, rows)
        with engine.begin() as conn:
            conn.execute(table.insert(), prepared_rows)
        return len(rows)
