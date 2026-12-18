"""PostgreSQL database adapter using psycopg2 and server-side cursors."""
from typing import Any, Dict, Iterator, List, Optional
from sqlalchemy import MetaData, Table, text
from sqlalchemy.engine import URL
from src.adapters.base import BaseDatabaseAdapter


class PostgreSQLAdapter(BaseDatabaseAdapter):
    """Adapter for PostgreSQL databases with server-side cursor streaming."""

    def _build_connection_url(self) -> URL:
        """Construct the PostgreSQL connection URL using psycopg2."""
        return URL.create(
            drivername="postgresql+psycopg2",
            username=self.params.username,
            password=self.params.get_raw_password(),
            host=self.params.host,
            port=self.params.port,
            database=self.params.database,
            query=(
                self.params.extra_params  # type: ignore[arg-type]
                if self.params.extra_params
                else None
            ),
        )

    def stream_query(
        self,
        query: str,
        chunk_size: int = 10000,
    ) -> Iterator[List[Dict[str, Any]]]:
        """Stream query results using server-side cursor in transaction."""
        with self._get_engine().connect() as conn:
            with conn.begin():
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
        """Atomically insert rows into the target PostgreSQL table."""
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
