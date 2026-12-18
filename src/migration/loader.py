"""Batch data loader with chunked commits and atomic rollbacks."""

from datetime import datetime, timezone
import json
from typing import Any, Dict, Iterator, List, Optional
import uuid
import sqlalchemy as sa
from sqlalchemy.engine import Engine

from src.core.coordinator import MigrationCancelledException
from src.core.interfaces import ICancellationToken, IMigrationObserver
from src.core.models import MigrationProgressEvent


class BatchDataLoader:
    """Inserts records in batches with atomic transactions and coercions."""

    def __init__(
        self,
        engine: Engine,
        target_table_name: str,
        schema_name: Optional[str] = None,
        column_mapping: Optional[Dict[str, str]] = None,
        transaction_mode: str = "chunked",  # "chunked" or "all_or_nothing"
        cancellation_token: Optional[ICancellationToken] = None,
        observer: Optional[IMigrationObserver] = None,
        truncate_target: bool = False,
        conflict_strategy: str = "append",  # "append", "upsert", "ignore"
        conflict_columns: Optional[List[str]] = None,
    ) -> None:
        self.engine = engine
        self.target_table_name = target_table_name
        self.schema_name = schema_name
        self.column_mapping = column_mapping or {}
        self.transaction_mode = transaction_mode
        self.token = cancellation_token
        self.observer = observer
        self.truncate_target = truncate_target
        self.conflict_strategy = (conflict_strategy or "append").lower()
        self.conflict_columns = [
            c.strip() for c in (conflict_columns or []) if c and c.strip()
        ]

        self.metadata = sa.MetaData(schema=self.schema_name)
        self.table = sa.Table(
            self.target_table_name,
            self.metadata,
            autoload_with=self.engine,
            schema=self.schema_name,
        )

        self._truncated = False

        # Build case-insensitive column map for target table
        self._target_cols_case: Dict[str, str] = {
            c.name.lower(): c.name for c in self.table.c
        }
        # Build normalized mapping (source_col_lower -> target_col_name)
        self._normalized_mapping: Dict[str, str] = {
            k.lower(): v for k, v in self.column_mapping.items()
        }

    def _is_cancelled(self) -> bool:
        if self.token is None:
            return False
        if callable(self.token.is_cancelled):
            return self.token.is_cancelled()
        return bool(self.token.is_cancelled)

    def _get_cancel_reason(self) -> str:
        return getattr(
            self.token, "cancel_reason", "Loading cancelled by user"
        )

    def _lookup_target_column_name(self, source_col: str) -> Optional[str]:
        """Resolve source column name to target table column name."""
        src_lower = source_col.lower()
        mapped_target = self._normalized_mapping.get(src_lower, source_col)
        return self._target_cols_case.get(mapped_target.lower())

    def _coerce_value(self, val: Any, target_col: sa.Column) -> Any:
        """Coerce source value to match target column expectations."""
        if val is None:
            return None

        # 1. JSON serialization for complex structures (dict, list)
        if isinstance(target_col.type, (sa.String, sa.Text)) and isinstance(
            val, (dict, list)
        ):
            return json.dumps(val)

        # 2. Boolean to Integer
        if isinstance(val, bool) and isinstance(
            target_col.type, (sa.Integer, sa.SmallInteger, sa.BigInteger)
        ):
            return 1 if val else 0

        # 3. Numeric/String to Boolean
        if isinstance(target_col.type, sa.Boolean) and not isinstance(
            val, bool
        ):
            if isinstance(val, (int, float)):
                return bool(val)
            if isinstance(val, str):
                return val.strip().lower() in ("true", "t", "1", "yes", "y")

        # 4. UUID to string
        if isinstance(val, uuid.UUID):
            return str(val)

        # 5. String to DateTime / Date coercion
        if isinstance(target_col.type, sa.DateTime) and isinstance(val, str):
            try:
                cleaned = val.replace("Z", "+00:00").strip()
                return datetime.fromisoformat(cleaned)
            except Exception:
                pass

        if isinstance(target_col.type, sa.Date) and isinstance(val, str):
            try:
                cleaned = val.strip()
                if " " in cleaned:
                    cleaned = cleaned.split(" ")[0]
                elif "T" in cleaned:
                    cleaned = cleaned.split("T")[0]
                return datetime.fromisoformat(cleaned).date()
            except Exception:
                pass

        return val

    def _prepare_record(self, record: Dict[str, Any]) -> Dict[str, Any]:
        """Filter and coerce fields for target table insertion."""
        prepared: Dict[str, Any] = {}
        for src_key, value in record.items():
            tgt_name = self._lookup_target_column_name(src_key)
            if tgt_name is None:
                continue

            tgt_col = self.table.c[tgt_name]
            prepared[tgt_name] = self._coerce_value(value, tgt_col)

        return prepared

    def _get_effective_conflict_columns(self) -> List[str]:
        """Resolve conflict columns against target table schema."""
        if self.conflict_columns:
            resolved: List[str] = []
            for col_name in self.conflict_columns:
                target_name = self._target_cols_case.get(col_name.lower())
                if target_name:
                    resolved.append(target_name)
                else:
                    resolved.append(col_name)
            if resolved:
                return resolved

        # Default to target table's primary keys
        return [c.name for c in self.table.primary_key.columns]

    def _deduplicate_chunk(
        self,
        prepared_chunk: List[Dict[str, Any]],
        conflict_cols: List[str],
    ) -> List[Dict[str, Any]]:
        """Deduplicate records within a single chunk by conflict keys.

        Prevents 'ON CONFLICT DO UPDATE cannot affect row a second time'
        errors in PostgreSQL and duplicates in batch upserts.
        """
        if not conflict_cols or len(prepared_chunk) <= 1:
            return prepared_chunk

        deduped: Dict[tuple, Dict[str, Any]] = {}
        for row in prepared_chunk:
            key = tuple(row.get(col) for col in conflict_cols)
            if self.conflict_strategy == "ignore":
                if key not in deduped:
                    deduped[key] = row
            else:
                # For upsert, latter occurrence in batch overwrites former
                deduped[key] = row

        return list(deduped.values())

    def _execute_mssql_merge(
        self,
        conn: sa.Connection,
        prepared_chunk: List[Dict[str, Any]],
        conflict_cols: List[str],
        has_identity: bool = False,
    ) -> None:
        """Execute T-SQL MERGE statement for SQL Server batch upsert."""
        if not prepared_chunk:
            return

        qualified_target = f"[{self.table.name}]"
        if self.schema_name:
            qualified_target = f"[{self.schema_name}].{qualified_target}"

        sample_keys = list(prepared_chunk[0].keys())
        conflict_set = {c.lower() for c in conflict_cols}
        non_conflict_cols = [
            c for c in sample_keys if c.lower() not in conflict_set
        ]

        params_select = ", ".join(f":{c} AS [{c}]" for c in sample_keys)
        on_clause = " AND ".join(
            f"target.[{c}] = src.[{c}]" for c in conflict_cols
        )

        merge_parts = [
            f"MERGE INTO {qualified_target} AS target",
            f"USING (SELECT {params_select}) AS src",
            f"ON {on_clause}",
        ]

        if self.conflict_strategy == "upsert" and non_conflict_cols:
            update_assignments = ", ".join(
                f"target.[{c}] = src.[{c}]" for c in non_conflict_cols
            )
            merge_parts.append(
                f"WHEN MATCHED THEN UPDATE SET {update_assignments}"
            )

        insert_cols = ", ".join(f"[{c}]" for c in sample_keys)
        source_vals = ", ".join(f"src.[{c}]" for c in sample_keys)
        merge_parts.append(
            f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) "
            f"VALUES ({source_vals});"
        )

        merge_sql = "\n".join(merge_parts)
        stmt = sa.text(merge_sql)

        if has_identity:
            conn.execute(sa.text(f"SET IDENTITY_INSERT {qualified_target} ON"))
            try:
                conn.execute(stmt, prepared_chunk)
            finally:
                conn.execute(
                    sa.text(f"SET IDENTITY_INSERT {qualified_target} OFF")
                )
        else:
            conn.execute(stmt, prepared_chunk)

    def _insert_chunk_with_conn(
        self,
        conn: sa.Connection,
        prepared_chunk: List[Dict[str, Any]],
    ) -> int:
        """Execute insert/upsert for prepared chunk with dialect handling."""
        if not prepared_chunk:
            return 0

        dialect_name = self.engine.dialect.name
        is_mssql = dialect_name == "mssql"
        is_postgres = dialect_name == "postgresql"
        is_sqlite = dialect_name == "sqlite"

        conflict_cols = self._get_effective_conflict_columns()
        if self.conflict_strategy in ("upsert", "ignore"):
            prepared_chunk = self._deduplicate_chunk(
                prepared_chunk, conflict_cols
            )

        has_identity = False
        if is_mssql:
            for col in self.table.c:
                is_ident = getattr(col, "identity", None) is not None
                is_pk_auto = col.primary_key and getattr(
                    col, "autoincrement", False
                ) is True
                if is_ident or is_pk_auto:
                    if any(col.name in row for row in prepared_chunk):
                        has_identity = True
                        break

        # 1. Standard append or missing conflict columns
        if self.conflict_strategy == "append" or not conflict_cols:
            if is_mssql and has_identity:
                qualified_table = f"[{self.table.name}]"
                if self.schema_name:
                    qualified_table = f"[{self.schema_name}].{qualified_table}"
                conn.execute(
                    sa.text(f"SET IDENTITY_INSERT {qualified_table} ON")
                )
                try:
                    conn.execute(self.table.insert(), prepared_chunk)
                finally:
                    conn.execute(
                        sa.text(f"SET IDENTITY_INSERT {qualified_table} OFF")
                    )
            else:
                conn.execute(self.table.insert(), prepared_chunk)
            return len(prepared_chunk)

        # 2. PostgreSQL Dialect (ON CONFLICT DO UPDATE / DO NOTHING)
        if is_postgres:
            from sqlalchemy.dialects.postgresql import insert as pg_insert

            stmt = pg_insert(self.table)
            if self.conflict_strategy == "ignore":
                stmt = stmt.on_conflict_do_nothing(
                    index_elements=conflict_cols
                )
            elif self.conflict_strategy == "upsert":
                conflict_set = {c.lower() for c in conflict_cols}
                update_cols = {
                    c.name: stmt.excluded[c.name]
                    for c in self.table.c
                    if c.name.lower() not in conflict_set
                    and not getattr(c, "identity", None)
                }
                if update_cols:
                    stmt = stmt.on_conflict_do_update(
                        index_elements=conflict_cols,
                        set_=update_cols,
                    )
                else:
                    stmt = stmt.on_conflict_do_nothing(
                        index_elements=conflict_cols
                    )
            conn.execute(stmt, prepared_chunk)
            return len(prepared_chunk)

        # 3. SQLite Dialect (ON CONFLICT DO UPDATE / DO NOTHING)
        if is_sqlite:
            from sqlalchemy.dialects.sqlite import insert as sqlite_insert

            sqlite_stmt = sqlite_insert(self.table)
            if self.conflict_strategy == "ignore":
                sqlite_stmt = sqlite_stmt.on_conflict_do_nothing(
                    index_elements=conflict_cols
                )
            elif self.conflict_strategy == "upsert":
                conflict_set = {c.lower() for c in conflict_cols}
                update_cols = {
                    c.name: sqlite_stmt.excluded[c.name]
                    for c in self.table.c
                    if c.name.lower() not in conflict_set
                }
                if update_cols:
                    sqlite_stmt = sqlite_stmt.on_conflict_do_update(
                        index_elements=conflict_cols,
                        set_=update_cols,
                    )
                else:
                    sqlite_stmt = sqlite_stmt.on_conflict_do_nothing(
                        index_elements=conflict_cols
                    )
            conn.execute(sqlite_stmt, prepared_chunk)
            return len(prepared_chunk)

        # 4. Microsoft SQL Server Dialect (MERGE)
        if is_mssql:
            self._execute_mssql_merge(
                conn=conn,
                prepared_chunk=prepared_chunk,
                conflict_cols=conflict_cols,
                has_identity=has_identity,
            )
            return len(prepared_chunk)

        # Fallback
        conn.execute(self.table.insert(), prepared_chunk)
        return len(prepared_chunk)

    def load_chunk(
        self,
        chunk: List[Dict[str, Any]],
        conn: Optional[sa.Connection] = None,
    ) -> int:
        """Atomically insert a single batch of records."""
        if self._is_cancelled():
            raise MigrationCancelledException(self._get_cancel_reason())

        prepared_chunk = [self._prepare_record(r) for r in chunk]
        if not prepared_chunk:
            return 0

        if conn is not None:
            if self.truncate_target and not self._truncated:
                conn.execute(self.table.delete())
                self._truncated = True
            return self._insert_chunk_with_conn(conn, prepared_chunk)
        else:
            with self.engine.begin() as local_conn:
                if self.truncate_target and not self._truncated:
                    local_conn.execute(self.table.delete())
                    self._truncated = True
                return self._insert_chunk_with_conn(local_conn, prepared_chunk)

    def _notify_chunk_completed(
        self,
        chunk_index: int,
        chunk_size: int,
        total_migrated: int,
    ) -> None:
        """Notify observer of completed batch insertion."""
        if self.observer is None:
            return

        if hasattr(self.observer, "on_chunk_completed"):
            try:
                self.observer.on_chunk_completed(
                    chunk_index=chunk_index,
                    chunk_size=chunk_size,
                    total_migrated=total_migrated,
                )
            except Exception:
                pass
        elif hasattr(self.observer, "notify_progress"):
            try:
                now_iso = datetime.now(timezone.utc).isoformat()
                event = MigrationProgressEvent(
                    migration_id="batch-loader",
                    status="RUNNING",
                    current_chunk=chunk_index + 1,
                    rows_migrated=total_migrated,
                    log_message=f"Chunk #{chunk_index + 1} loaded.",
                    timestamp=now_iso,
                )
                self.observer.notify_progress(event)
            except Exception:
                pass

    def load_all_chunks(
        self,
        chunks_iterator: Iterator[List[Dict[str, Any]]],
    ) -> int:
        """Stream chunks through insertion with selected transaction mode."""
        total_migrated = 0

        if self.transaction_mode == "all_or_nothing":
            with self.engine.begin() as conn:
                if self.truncate_target and not self._truncated:
                    conn.execute(self.table.delete())
                    self._truncated = True

                for chunk_idx, raw_chunk in enumerate(chunks_iterator):
                    if self._is_cancelled():
                        raise MigrationCancelledException(
                            self._get_cancel_reason()
                        )

                    prepared = [self._prepare_record(r) for r in raw_chunk]
                    if prepared:
                        inserted = self._insert_chunk_with_conn(conn, prepared)
                        total_migrated += inserted
                        self._notify_chunk_completed(
                            chunk_idx, inserted, total_migrated
                        )
        else:
            for chunk_idx, raw_chunk in enumerate(chunks_iterator):
                if self._is_cancelled():
                    raise MigrationCancelledException(
                        self._get_cancel_reason()
                    )

                prepared = [self._prepare_record(r) for r in raw_chunk]
                if not prepared:
                    continue

                with self.engine.begin() as conn:
                    if self.truncate_target and not self._truncated:
                        conn.execute(self.table.delete())
                        self._truncated = True
                    inserted = self._insert_chunk_with_conn(conn, prepared)

                total_migrated += inserted
                self._notify_chunk_completed(
                    chunk_idx, inserted, total_migrated
                )

        return total_migrated
