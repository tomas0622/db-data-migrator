"""Schema validation matrix and canonical type compatibility engine."""

from enum import Enum
import re
from typing import Any, Dict, List, Optional, Set, Tuple

from src.core.interfaces import ISchemaValidator
from src.core.models import (
    ColumnDiff,
    ColumnMeta,
    DiffStatus,
    TableSchema,
    ValidationReport,
)


class CanonicalTypeFamily(str, Enum):
    """Canonical classification families for database column types."""
    INTEGER = "INTEGER"
    FLOAT = "FLOAT"
    DECIMAL = "DECIMAL"
    STRING = "STRING"
    DATETIME = "DATETIME"
    BOOLEAN = "BOOLEAN"
    UUID = "UUID"
    BINARY = "BINARY"
    JSON = "JSON"
    UNKNOWN = "UNKNOWN"


# Mapping from normalized type keywords to canonical family and byte width
INTEGER_TYPES: Dict[str, int] = {
    "tinyint": 1,
    "int1": 1,
    "smallint": 2,
    "int2": 2,
    "integer": 4,
    "int": 4,
    "int4": 4,
    "mediumint": 4,
    "bigint": 8,
    "int8": 8,
}

FLOAT_TYPES: Dict[str, int] = {
    "real": 4,
    "float4": 4,
    "float": 8,
    "float8": 8,
    "double": 8,
    "double precision": 8,
}

DECIMAL_TYPES: Set[str] = {
    "decimal",
    "numeric",
    "dec",
    "money",
    "smallmoney",
    "fixed",
}

STRING_TYPES: Set[str] = {
    "char",
    "nchar",
    "character",
    "bpchar",
    "varchar",
    "nvarchar",
    "character varying",
    "text",
    "ntext",
    "clob",
    "tinytext",
    "mediumtext",
    "longtext",
    "string",
}

DATETIME_TYPES: Set[str] = {
    "date",
    "time",
    "timestamp",
    "datetime",
    "datetime2",
    "timestamptz",
    "datetimeoffset",
    "smalldatetime",
    "timestamp without time zone",
    "timestamp with time zone",
    "time without time zone",
    "time with time zone",
}

BOOLEAN_TYPES: Set[str] = {
    "boolean",
    "bool",
    "bit",
}

UUID_TYPES: Set[str] = {
    "uuid",
    "uniqueidentifier",
}

BINARY_TYPES: Set[str] = {
    "bytea",
    "binary",
    "varbinary",
    "blob",
    "tinyblob",
    "mediumblob",
    "longblob",
    "image",
}

JSON_TYPES: Set[str] = {
    "json",
    "jsonb",
}


def parse_type_string(
    type_str: str,
) -> Tuple[str, Optional[int], Optional[int], Optional[int]]:
    """Parse raw SQL type string into (base_name, length, precision, scale).

    Examples:
        'VARCHAR(255)' -> ('varchar', 255, None, None)
        'NUMERIC(12, 2)' -> ('numeric', None, 12, 2)
        'FLOAT(53)' -> ('float', None, 53, None)
    """
    clean = type_str.strip().lower()
    match = re.match(r"^([a-z0-9_ ]+?)(?:\s*\(\s*([^)]+)\s*\))?$", clean)
    if not match:
        return clean, None, None, None

    base_name = match.group(1).strip()
    params = match.group(2)

    length: Optional[int] = None
    precision: Optional[int] = None
    scale: Optional[int] = None

    if params:
        param_parts = [p.strip() for p in params.split(",")]
        if len(param_parts) == 1:
            p_val = param_parts[0]
            if p_val.lower() == "max":
                length = None
            elif p_val.isdigit():
                val = int(p_val)
                if base_name in STRING_TYPES or base_name in BINARY_TYPES:
                    length = val
                elif base_name in ("numeric", "decimal", "float"):
                    precision = val
                else:
                    length = val
        elif len(param_parts) >= 2:
            if param_parts[0].isdigit():
                precision = int(param_parts[0])
            if param_parts[1].isdigit():
                scale = int(param_parts[1])

    return base_name, length, precision, scale


def classify_column(
    col: ColumnMeta,
) -> Tuple[CanonicalTypeFamily, Dict[str, Any]]:
    """Classify a column into its canonical family and metadata."""
    type_str = col.raw_type if col.raw_type else col.data_type
    base_name, p_len, p_prec, p_scale = parse_type_string(type_str)

    length = col.max_length if col.max_length is not None else col.length
    if length is None:
        length = p_len

    precision = col.precision if col.precision is not None else p_prec
    scale = col.scale if col.scale is not None else p_scale

    meta: Dict[str, Any] = {
        "base_name": base_name,
        "length": length,
        "precision": precision,
        "scale": scale,
    }

    # 1. Check INTEGER
    if base_name in INTEGER_TYPES:
        meta["bytes"] = INTEGER_TYPES[base_name]
        return CanonicalTypeFamily.INTEGER, meta

    # 2. Check FLOAT
    if base_name in FLOAT_TYPES:
        is_4b = base_name in ("real", "float4") or (
            precision and precision <= 24
        )
        meta["bytes"] = 4 if is_4b else 8
        return CanonicalTypeFamily.FLOAT, meta

    # 3. Check DECIMAL
    if base_name in DECIMAL_TYPES:
        return CanonicalTypeFamily.DECIMAL, meta

    # 4. Check STRING
    is_str = (
        base_name in STRING_TYPES
        or "varchar" in base_name
        or "text" in base_name
        or "char" in base_name
    )
    if is_str:
        if "text" in base_name or "clob" in base_name:
            meta["length"] = None
        return CanonicalTypeFamily.STRING, meta

    # 5. Check DATETIME
    is_dt = (
        base_name in DATETIME_TYPES
        or "timestamp" in base_name
        or "date" in base_name
        or "time" in base_name
    )
    if is_dt:
        if base_name == "date":
            meta["subtype"] = "date"
        elif (
            "time" in base_name
            and "timestamp" not in base_name
            and "datetime" not in base_name
        ):
            meta["subtype"] = "time"
        elif (
            "tz" in base_name
            or "with time zone" in base_name
            or "offset" in base_name
        ):
            meta["subtype"] = "timestamptz"
        elif base_name == "smalldatetime":
            meta["subtype"] = "smalldatetime"
        elif base_name == "datetime":
            meta["subtype"] = "legacy_datetime"
        else:
            meta["subtype"] = "datetime"
        return CanonicalTypeFamily.DATETIME, meta

    # 6. Check BOOLEAN
    if base_name in BOOLEAN_TYPES:
        return CanonicalTypeFamily.BOOLEAN, meta

    # 7. Check UUID
    if base_name in UUID_TYPES:
        return CanonicalTypeFamily.UUID, meta

    # 8. Check BINARY
    is_bin = (
        base_name in BINARY_TYPES
        or "blob" in base_name
        or "bytea" in base_name
    )
    if is_bin:
        return CanonicalTypeFamily.BINARY, meta

    # 9. Check JSON
    if base_name in JSON_TYPES:
        return CanonicalTypeFamily.JSON, meta

    return CanonicalTypeFamily.UNKNOWN, meta


class SchemaValidator(ISchemaValidator):
    """Schema compatibility validator with truncation risk analysis."""

    def validate(
        self,
        source_schema: TableSchema,
        target_schema: TableSchema,
        column_mapping: Optional[Dict[str, str]] = None,
    ) -> ValidationReport:
        """Compare schemas and generate a structured validation report."""
        mapping = column_mapping or {}
        normalized_mapping: Dict[str, str] = {
            k.lower(): v for k, v in mapping.items()
        }

        diffs: List[ColumnDiff] = []
        matched_columns = 0

        target_cols_map: Dict[str, ColumnMeta] = {
            c.name.lower(): c for c in target_schema.columns
        }
        accounted_target_cols: Set[str] = set()

        for src_col in source_schema.columns:
            tgt_name = normalized_mapping.get(
                src_col.name.lower(), src_col.name
            )
            tgt_col = target_cols_map.get(tgt_name.lower())

            if tgt_col is None:
                diffs.append(
                    ColumnDiff(
                        source_name=src_col.name,
                        target_name=None,
                        source_type=src_col.data_type,
                        target_type=None,
                        status=DiffStatus.MISSING_IN_TARGET,
                        risk_level="MEDIUM",
                        message=(
                            f"Column '{src_col.name}' exists in source "
                            f"table '{source_schema.table_name}' but is "
                            f"missing in target table "
                            f"'{target_schema.table_name}'. Data dropped."
                        ),
                    )
                )
                continue

            accounted_target_cols.add(tgt_col.name.lower())
            diff = self._compare_columns(src_col, tgt_col)
            diffs.append(diff)
            if diff.status in (DiffStatus.MATCH, DiffStatus.COMPATIBLE):
                matched_columns += 1

        # Check for unmapped / unvisited target columns
        for tgt_col in target_schema.columns:
            if tgt_col.name.lower() not in accounted_target_cols:
                is_blocking = (not tgt_col.is_nullable) and (
                    tgt_col.default is None
                )
                msg = (
                    f"Column '{tgt_col.name}' exists in target but not in "
                    "source. "
                    + (
                        "BLOCKING: Target column is NOT NULL and "
                        "lacks default."
                        if is_blocking
                        else "Column will receive NULL or default value."
                    )
                )
                diffs.append(
                    ColumnDiff(
                        source_name=None,
                        target_name=tgt_col.name,
                        source_type=None,
                        target_type=tgt_col.data_type,
                        status=DiffStatus.MISSING_IN_SOURCE,
                        risk_level="BLOCKING" if is_blocking else "NONE",
                        message=msg,
                    )
                )

        has_blocking = any(
            d.risk_level == "BLOCKING" or d.status == DiffStatus.INCOMPATIBLE
            for d in diffs
        )
        has_warnings = any(
            d.risk_level in ("LOW", "MEDIUM", "HIGH")
            or d.status
            in (DiffStatus.WARNING_TRUNCATION, DiffStatus.MISSING_IN_TARGET)
            for d in diffs
        )
        is_valid = not has_blocking

        total_source = len(source_schema.columns)
        total_target = len(target_schema.columns)

        pass_txt = "PASSED" if is_valid else "FAILED"
        summary_parts = [
            f"Validation {pass_txt}. "
            f"Source columns: {total_source}, Target columns: {total_target}, "
            f"Matched: {matched_columns}."
        ]
        if has_blocking:
            b_cnt = sum(
                1
                for d in diffs
                if d.risk_level == "BLOCKING"
                or d.status == DiffStatus.INCOMPATIBLE
            )
            summary_parts.append(
                f" {b_cnt} blocking error(s) prevent migration."
            )
        elif has_warnings:
            w_cnt = sum(
                1
                for d in diffs
                if d.risk_level in ("LOW", "MEDIUM", "HIGH")
                or d.status in (
                    DiffStatus.WARNING_TRUNCATION,
                    DiffStatus.MISSING_IN_TARGET,
                )
            )
            summary_parts.append(f" {w_cnt} non-blocking warning(s) detected.")
        else:
            summary_parts.append(
                " Schemas are 100% compatible with no truncation risks."
            )

        return ValidationReport(
            source_table=source_schema.table_name,
            target_table=target_schema.table_name,
            diffs=diffs,
            is_valid=is_valid,
            has_warnings=has_warnings,
            has_blocking_errors=has_blocking,
            summary="".join(summary_parts),
            total_columns_source=total_source,
            total_columns_target=total_target,
            matched_columns=matched_columns,
        )

    def _compare_columns(
        self,
        src: ColumnMeta,
        tgt: ColumnMeta,
    ) -> ColumnDiff:
        """Compare a single source and target column pair."""
        src_family, src_meta = classify_column(src)
        tgt_family, tgt_meta = classify_column(tgt)

        status: DiffStatus = DiffStatus.MATCH
        risk_level: str = "NONE"
        messages: List[str] = []

        same_family = (
            src_family == tgt_family
            and src_family != CanonicalTypeFamily.UNKNOWN
        )
        if same_family:
            status, risk_level, type_msg = self._compare_same_family(
                src, tgt, src_family, src_meta, tgt_meta
            )
            if type_msg:
                messages.append(type_msg)
        else:
            status, risk_level, type_msg = self._compare_cross_family(
                src, tgt, src_family, tgt_family, src_meta, tgt_meta
            )
            if type_msg:
                messages.append(type_msg)

        # Nullability constraint check
        if status != DiffStatus.INCOMPATIBLE and risk_level != "BLOCKING":
            if src.is_nullable and not tgt.is_nullable:
                null_msg = (
                    "Nullability conflict: source column is nullable but "
                    "target is NOT NULL. Rows with NULL values will fail."
                )
                messages.append(null_msg)
                if status in (DiffStatus.MATCH, DiffStatus.COMPATIBLE):
                    status = DiffStatus.WARNING_TRUNCATION
                if risk_level in ("NONE", "LOW"):
                    risk_level = "MEDIUM"

        msg_str = (
            " | ".join(messages) if messages else "Types match exactly."
        )
        return ColumnDiff(
            source_name=src.name,
            target_name=tgt.name,
            source_type=src.data_type,
            target_type=tgt.data_type,
            status=status,
            risk_level=risk_level,
            message=msg_str,
        )

    def _compare_same_family(
        self,
        src: ColumnMeta,
        tgt: ColumnMeta,
        family: CanonicalTypeFamily,
        src_meta: Dict[str, Any],
        tgt_meta: Dict[str, Any],
    ) -> Tuple[DiffStatus, str, str]:
        """Compare types within the same canonical family."""
        if family == CanonicalTypeFamily.INTEGER:
            s_bytes = src_meta.get("bytes", 4)
            t_bytes = tgt_meta.get("bytes", 4)
            if t_bytes >= s_bytes:
                is_exact = (
                    t_bytes == s_bytes
                    and src_meta["base_name"] == tgt_meta["base_name"]
                )
                if is_exact:
                    return DiffStatus.MATCH, "NONE", "Integer types match."
                return (
                    DiffStatus.COMPATIBLE,
                    "NONE",
                    f"Safe integer widening ({s_bytes}B -> {t_bytes}B).",
                )
            return (
                DiffStatus.WARNING_TRUNCATION,
                "MEDIUM",
                f"Potential integer overflow: source is {s_bytes}B "
                f"({src.data_type}) but target is {t_bytes}B "
                f"({tgt.data_type}).",
            )

        if family == CanonicalTypeFamily.FLOAT:
            s_bytes = src_meta.get("bytes", 8)
            t_bytes = tgt_meta.get("bytes", 8)
            if t_bytes >= s_bytes:
                is_exact = (
                    t_bytes == s_bytes
                    and src_meta["base_name"] == tgt_meta["base_name"]
                )
                if is_exact:
                    return DiffStatus.MATCH, "NONE", "Float types match."
                return (
                    DiffStatus.COMPATIBLE,
                    "NONE",
                    f"Safe float widening ({s_bytes}B -> {t_bytes}B).",
                )
            return (
                DiffStatus.WARNING_TRUNCATION,
                "MEDIUM",
                f"Precision loss: source is {s_bytes}B float but target is "
                f"{t_bytes}B float.",
            )

        if family == CanonicalTypeFamily.DECIMAL:
            s_p = src_meta.get("precision")
            s_s = src_meta.get("scale")
            t_p = tgt_meta.get("precision")
            t_s = tgt_meta.get("scale")

            if (
                s_p is not None
                and s_s is not None
                and t_p is not None
                and t_s is not None
            ):
                if t_p == s_p and t_s == s_s:
                    return (
                        DiffStatus.MATCH,
                        "NONE",
                        f"Decimal precision ({s_p}, {s_s}) matches.",
                    )
                if t_p >= s_p and t_s >= s_s:
                    return (
                        DiffStatus.COMPATIBLE,
                        "NONE",
                        f"Safe decimal expansion: ({s_p}, {s_s}) -> "
                        f"({t_p}, {t_s}).",
                    )
                if t_s < s_s:
                    return (
                        DiffStatus.WARNING_TRUNCATION,
                        "MEDIUM",
                        f"Fractional precision loss: source scale {s_s} "
                        f"exceeds target scale {t_s}.",
                    )
                s_int = s_p - s_s
                t_int = t_p - t_s
                if t_int < s_int:
                    return (
                        DiffStatus.WARNING_TRUNCATION,
                        "HIGH",
                        f"Decimal overflow risk: source supports {s_int} "
                        f"integer digits but target supports {t_int}.",
                    )
                return (
                    DiffStatus.WARNING_TRUNCATION,
                    "MEDIUM",
                    f"Decimal precision reduction: ({s_p}, {s_s}) -> "
                    f"({t_p}, {t_s}).",
                )
            return DiffStatus.COMPATIBLE, "NONE", "Compatible decimal types."

        if family == CanonicalTypeFamily.STRING:
            s_len = src_meta.get("length")
            t_len = tgt_meta.get("length")

            if s_len is None:
                if t_len is None:
                    return (
                        DiffStatus.MATCH,
                        "NONE",
                        "Both string columns are unbounded text.",
                    )
                return (
                    DiffStatus.WARNING_TRUNCATION,
                    "HIGH",
                    f"Data truncation risk: unbounded source text "
                    f"({src.data_type}) mapped to target VARCHAR({t_len}).",
                )

            if t_len is None:
                return (
                    DiffStatus.COMPATIBLE,
                    "NONE",
                    f"Safe string widening: ({s_len}) to unbounded.",
                )
            if t_len >= s_len:
                is_exact = (
                    t_len == s_len
                    and src_meta["base_name"] == tgt_meta["base_name"]
                )
                if is_exact:
                    return (
                        DiffStatus.MATCH,
                        "NONE",
                        f"String lengths match ({s_len}).",
                    )
                return (
                    DiffStatus.COMPATIBLE,
                    "NONE",
                    f"Safe string length widening ({s_len} -> {t_len}).",
                )
            return (
                DiffStatus.WARNING_TRUNCATION,
                "HIGH",
                f"Data truncation risk: source max length ({s_len}) exceeds "
                f"target max length ({t_len}).",
            )

        if family == CanonicalTypeFamily.DATETIME:
            s_sub = src_meta.get("subtype", "datetime")
            t_sub = tgt_meta.get("subtype", "datetime")

            if s_sub == t_sub:
                return (
                    DiffStatus.MATCH,
                    "NONE",
                    f"Datetime types match ({s_sub}).",
                )

            if s_sub == "date" and t_sub in ("datetime", "timestamptz"):
                return (
                    DiffStatus.COMPATIBLE,
                    "NONE",
                    "Date safely expands to DateTime.",
                )

            is_dt_to_date = (
                s_sub in ("datetime", "timestamptz", "legacy_datetime")
                and t_sub == "date"
            )
            if is_dt_to_date:
                return (
                    DiffStatus.WARNING_TRUNCATION,
                    "MEDIUM",
                    "DateTime to Date truncation: time component dropped.",
                )

            if t_sub == "legacy_datetime" and s_sub in (
                "datetime",
                "timestamptz",
            ):
                return (
                    DiffStatus.WARNING_TRUNCATION,
                    "MEDIUM",
                    "MSSQL legacy DATETIME has 3.33ms rounding precision.",
                )

            if s_sub == "timestamptz" and t_sub in (
                "datetime",
                "legacy_datetime",
            ):
                return (
                    DiffStatus.WARNING_TRUNCATION,
                    "LOW",
                    "Timestamp with timezone converted to timezone-naive.",
                )

            return (
                DiffStatus.COMPATIBLE,
                "NONE",
                f"Compatible datetime conversion ({s_sub} -> {t_sub}).",
            )

        if family == CanonicalTypeFamily.BOOLEAN:
            return DiffStatus.MATCH, "NONE", "Boolean types match."

        if family == CanonicalTypeFamily.UUID:
            return DiffStatus.MATCH, "NONE", "UUID types match."

        if family == CanonicalTypeFamily.BINARY:
            s_len = src_meta.get("length")
            t_len = tgt_meta.get("length")
            if s_len and t_len and t_len < s_len:
                return (
                    DiffStatus.WARNING_TRUNCATION,
                    "HIGH",
                    f"Binary truncation risk: {s_len} > {t_len}.",
                )
            return DiffStatus.MATCH, "NONE", "Binary types match."

        if family == CanonicalTypeFamily.JSON:
            return DiffStatus.MATCH, "NONE", "JSON types match."

        return DiffStatus.COMPATIBLE, "LOW", "Types belong to same family."

    def _compare_cross_family(
        self,
        src: ColumnMeta,
        tgt: ColumnMeta,
        src_family: CanonicalTypeFamily,
        tgt_family: CanonicalTypeFamily,
        src_meta: Dict[str, Any],
        tgt_meta: Dict[str, Any],
    ) -> Tuple[DiffStatus, str, str]:
        """Evaluate compatibility and risks across canonical families."""
        # 1. Integer -> Float / Decimal
        if src_family == CanonicalTypeFamily.INTEGER and tgt_family in (
            CanonicalTypeFamily.FLOAT,
            CanonicalTypeFamily.DECIMAL,
        ):
            return (
                DiffStatus.COMPATIBLE,
                "NONE",
                "Safe numeric widening from Integer to Float/Decimal.",
            )

        # 2. Float / Decimal -> Integer
        if (
            src_family in (
                CanonicalTypeFamily.FLOAT,
                CanonicalTypeFamily.DECIMAL,
            )
            and tgt_family == CanonicalTypeFamily.INTEGER
        ):
            return (
                DiffStatus.WARNING_TRUNCATION,
                "MEDIUM",
                f"Numeric truncation risk: converting {src_family.value} "
                "to Integer drops fractional parts and risks overflow.",
            )

        # 3. Float <-> Decimal
        if (
            src_family == CanonicalTypeFamily.FLOAT
            and tgt_family == CanonicalTypeFamily.DECIMAL
        ) or (
            src_family == CanonicalTypeFamily.DECIMAL
            and tgt_family == CanonicalTypeFamily.FLOAT
        ):
            return (
                DiffStatus.COMPATIBLE,
                "LOW",
                "Float and Decimal conversion has minor representation diff.",
            )

        # 4. Boolean <-> Integer
        if (
            src_family == CanonicalTypeFamily.BOOLEAN
            and tgt_family == CanonicalTypeFamily.INTEGER
        ) or (
            src_family == CanonicalTypeFamily.INTEGER
            and tgt_family == CanonicalTypeFamily.BOOLEAN
        ):
            return (
                DiffStatus.COMPATIBLE,
                "NONE",
                "Boolean and Integer (0/1) are coercible.",
            )

        # 5. UUID <-> String
        if (
            src_family == CanonicalTypeFamily.UUID
            and tgt_family == CanonicalTypeFamily.STRING
        ):
            t_len = tgt_meta.get("length")
            if t_len is not None and t_len < 36:
                return (
                    DiffStatus.WARNING_TRUNCATION,
                    "HIGH",
                    "UUID requires 36 characters, but target string "
                    f"length is {t_len}.",
                )
            return (
                DiffStatus.COMPATIBLE,
                "NONE",
                "UUID represented as standard 36-character string.",
            )

        # 6. JSON <-> String
        if (
            src_family == CanonicalTypeFamily.JSON
            and tgt_family == CanonicalTypeFamily.STRING
        ):
            return (
                DiffStatus.COMPATIBLE,
                "LOW",
                "JSON structures serialized to string.",
            )

        # 7. Numeric / DateTime -> String
        if (
            src_family
            in (
                CanonicalTypeFamily.INTEGER,
                CanonicalTypeFamily.FLOAT,
                CanonicalTypeFamily.DECIMAL,
                CanonicalTypeFamily.DATETIME,
            )
            and tgt_family == CanonicalTypeFamily.STRING
        ):
            return (
                DiffStatus.COMPATIBLE,
                "LOW",
                f"{src_family.value} formatted as string in target.",
            )

        return (
            DiffStatus.INCOMPATIBLE,
            "BLOCKING",
            f"Incompatible types: cannot convert source '{src.data_type}' "
            f"({src_family.value}) to target '{tgt.data_type}' "
            f"({tgt_family.value}).",
        )
