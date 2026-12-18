"""Microsoft SQL Server database adapter using pyodbc."""
from typing import Any, Dict, Iterator, List, Optional
from sqlalchemy import MetaData, Table, create_engine, inspect, text
from sqlalchemy.engine import Engine, URL
from src.adapters.base import BaseDatabaseAdapter


class SQLServerAdapter(BaseDatabaseAdapter):
    """Adapter for Microsoft SQL Server with ODBC Driver 17."""

    def _build_connection_url(self) -> URL:
        """Construct the SQL Server connection URL using mssql+pyodbc."""
        driver = (
            self.params.driver
            or self.params.extra_params.get("driver")
            or "ODBC Driver 17 for SQL Server"
        )
        query_params = dict(self.params.extra_params)
        query_params["driver"] = driver

        return URL.create(
            drivername="mssql+pyodbc",
            username=self.params.username,
            password=self.params.get_raw_password(),
            host=self.params.host,
            port=self.params.port,
            database=self.params.database,
            query=query_params,
        )

    def _create_engine(self) -> Engine:
        """Instantiate SQLAlchemy engine configured with fast_executemany."""
        url = self._build_connection_url()
        return create_engine(url, fast_executemany=True, pool_pre_ping=True)

    def stream_query(
        self,
        query: str,
        chunk_size: int = 10000,
    ) -> Iterator[List[Dict[str, Any]]]:
        """Stream records in memory-bounded batches."""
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
        """Bulk insert rows with dynamic IDENTITY_INSERT management."""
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

        preparer = engine.dialect.identifier_preparer
        quoted_table = preparer.quote(table_name)
        if schema:
            qualified_name = f"{preparer.quote(schema)}.{quoted_table}"
        else:
            qualified_name = quoted_table

        # Inspect table to detect identity / autoincrement columns
        inspector = inspect(engine)
        columns = inspector.get_columns(table_name, schema=schema)
        identity_cols = {
            col["name"]
            for col in columns
            if col.get("autoincrement") is True
            or col.get("identity") is not None
        }

        # Check if rows populate identity column values
        needs_identity_insert = bool(
            identity_cols and identity_cols.intersection(rows[0].keys())
        )

        prepared_rows = self._sanitize_rows_for_insert(table, rows)

        with engine.begin() as conn:
            if needs_identity_insert:
                conn.execute(
                    text(f"SET IDENTITY_INSERT {qualified_name} ON")
                )
            conn.execute(table.insert(), prepared_rows)
            if needs_identity_insert:
                conn.execute(
                    text(f"SET IDENTITY_INSERT {qualified_name} OFF")
                )

        return len(rows)
