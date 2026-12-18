"""Chunked data extractor using SQLAlchemy 2.0 streaming and cursors."""

from typing import Any, Dict, Iterator, List, Optional
import sqlalchemy as sa
from sqlalchemy.engine import Engine

from src.core.coordinator import MigrationCancelledException
from src.core.interfaces import ICancellationToken


class ChunkedDataExtractor:
    """Streams records in memory-bounded chunks using server-side cursors."""

    def __init__(
        self,
        engine: Engine,
        table_name: Optional[str] = None,
        custom_query: Optional[str] = None,
        columns: Optional[List[str]] = None,
        date_column: Optional[str] = None,
        date_from: Optional[str] = None,
        date_to: Optional[str] = None,
        cancellation_token: Optional[ICancellationToken] = None,
        schema_name: Optional[str] = None,
    ) -> None:
        if not table_name and not custom_query:
            raise ValueError(
                "Either table_name or custom_query must be provided."
            )

        self.engine = engine
        self.table_name = table_name
        self.custom_query = custom_query
        self.columns = columns
        self.date_column = date_column
        self.date_from = date_from
        self.date_to = date_to
        self.token = cancellation_token
        self.schema_name = schema_name

    def _is_cancelled(self) -> bool:
        if self.token is None:
            return False
        if callable(self.token.is_cancelled):
            return self.token.is_cancelled()
        return bool(self.token.is_cancelled)

    def _get_cancel_reason(self) -> str:
        return getattr(
            self.token, "cancel_reason", "Extraction cancelled by user"
        )

    def _build_statement(self) -> sa.Executable:
        """Construct the SQL statement for extraction."""
        if self.custom_query:
            return sa.text(self.custom_query)

        metadata = sa.MetaData(schema=self.schema_name)
        table = sa.Table(
            self.table_name,  # type: ignore
            metadata,
            autoload_with=self.engine,
            schema=self.schema_name,
        )

        if self.columns:
            selected = [table.c[c] for c in self.columns if c in table.c]
            stmt = sa.select(*selected) if selected else sa.select(table)
        else:
            stmt = sa.select(table)

        if self.date_column and self.date_column in table.c:
            col = table.c[self.date_column]
            if self.date_from:
                stmt = stmt.where(col >= self.date_from)
            if self.date_to:
                stmt = stmt.where(col <= self.date_to)

        return stmt

    def stream_chunks(
        self,
        chunk_size: int = 5000,
    ) -> Iterator[List[Dict[str, Any]]]:
        """Yield rows in chunks of size chunk_size with minimal memory."""
        if self._is_cancelled():
            raise MigrationCancelledException(self._get_cancel_reason())

        stmt = self._build_statement()
        stream_stmt = stmt.execution_options(
            stream_results=True,
            yield_per=chunk_size,
            max_row_buffer=chunk_size,
        )

        with self.engine.connect() as conn:
            # Active transaction block enables PostgreSQL named cursors
            with conn.begin():
                result = conn.execute(stream_stmt)
                mappings_result = result.mappings()

                for partition in mappings_result.partitions(chunk_size):
                    if self._is_cancelled():
                        result.close()
                        raise MigrationCancelledException(
                            self._get_cancel_reason()
                        )

                    chunk_data = [dict(row) for row in partition]
                    if chunk_data:
                        yield chunk_data

    def __iter__(self) -> Iterator[List[Dict[str, Any]]]:
        """Enable default iteration over chunks with default chunk_size."""
        return self.stream_chunks()
