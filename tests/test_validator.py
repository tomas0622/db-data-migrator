"""Unit test suite for SchemaValidator and type compatibility matrix."""

from pathlib import Path
import sys
import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.core.models import (  # noqa: E402
    ColumnMeta,
    DiffStatus,
    TableSchema,
)
from src.core.validator import (  # noqa: E402
    CanonicalTypeFamily,
    SchemaValidator,
    classify_column,
    parse_type_string,
)


@pytest.fixture
def validator() -> SchemaValidator:
    """Fixture providing a fresh SchemaValidator instance."""
    return SchemaValidator()


# ---------------------------------------------------------------------------
# Tier 1: Canonical Type Classification Tests
# ---------------------------------------------------------------------------

def test_parse_type_string_variants():
    """Verify type parser extracts base name, length, precision, and scale."""
    base, length, prec, scale = parse_type_string("VARCHAR(255)")
    assert base == "varchar"
    assert length == 255
    assert prec is None
    assert scale is None

    base, length, prec, scale = parse_type_string("NUMERIC(14, 4)")
    assert base == "numeric"
    assert prec == 14
    assert scale == 4

    base, length, prec, scale = parse_type_string("NVARCHAR(MAX)")
    assert base == "nvarchar"
    assert length is None

    base, length, prec, scale = parse_type_string("BIGINT")
    assert base == "bigint"
    assert length is None


def test_classify_all_canonical_families():
    """Verify correct classification across all 9 canonical families."""
    cases = [
        ("int", CanonicalTypeFamily.INTEGER),
        ("BIGINT", CanonicalTypeFamily.INTEGER),
        ("TINYINT", CanonicalTypeFamily.INTEGER),
        ("float4", CanonicalTypeFamily.FLOAT),
        ("double precision", CanonicalTypeFamily.FLOAT),
        ("NUMERIC(10, 2)", CanonicalTypeFamily.DECIMAL),
        ("DECIMAL(18, 0)", CanonicalTypeFamily.DECIMAL),
        ("varchar(100)", CanonicalTypeFamily.STRING),
        ("TEXT", CanonicalTypeFamily.STRING),
        ("DATE", CanonicalTypeFamily.DATETIME),
        ("TIMESTAMP WITH TIME ZONE", CanonicalTypeFamily.DATETIME),
        ("DATETIME2", CanonicalTypeFamily.DATETIME),
        ("BOOLEAN", CanonicalTypeFamily.BOOLEAN),
        ("BIT", CanonicalTypeFamily.BOOLEAN),
        ("UUID", CanonicalTypeFamily.UUID),
        ("UNIQUEIDENTIFIER", CanonicalTypeFamily.UUID),
        ("BYTEA", CanonicalTypeFamily.BINARY),
        ("VARBINARY(MAX)", CanonicalTypeFamily.BINARY),
        ("JSON", CanonicalTypeFamily.JSON),
        ("JSONB", CanonicalTypeFamily.JSON),
    ]
    for raw_type, expected_family in cases:
        col = ColumnMeta(name="col", data_type=raw_type, raw_type=raw_type)
        family, _ = classify_column(col)
        assert family == expected_family, f"Failed for {raw_type}"


# ---------------------------------------------------------------------------
# Tier 2: Truncation Risk and Type Compatibility Tests
# ---------------------------------------------------------------------------

def test_integer_widening_is_compatible(validator: SchemaValidator):
    """Integer widening (SMALLINT -> BIGINT) should be COMPATIBLE."""
    src = TableSchema(
        table_name="t1",
        columns=[
            ColumnMeta(name="id", data_type="SMALLINT", is_nullable=False)
        ],
    )
    tgt = TableSchema(
        table_name="t2",
        columns=[
            ColumnMeta(name="id", data_type="BIGINT", is_nullable=False)
        ],
    )
    report = validator.validate(src, tgt)
    assert report.is_valid is True
    assert report.has_warnings is False
    assert report.diffs[0].status == DiffStatus.COMPATIBLE
    assert report.diffs[0].risk_level == "NONE"


def test_integer_narrowing_has_truncation_warning(validator: SchemaValidator):
    """Integer narrowing (BIGINT -> INT) should produce WARNING."""
    src = TableSchema(
        table_name="t1",
        columns=[
            ColumnMeta(name="val", data_type="BIGINT", is_nullable=False)
        ],
    )
    tgt = TableSchema(
        table_name="t2",
        columns=[
            ColumnMeta(name="val", data_type="INTEGER", is_nullable=False)
        ],
    )
    report = validator.validate(src, tgt)
    assert report.is_valid is True
    assert report.has_warnings is True
    assert report.diffs[0].status == DiffStatus.WARNING_TRUNCATION
    assert report.diffs[0].risk_level == "MEDIUM"
    assert "overflow" in report.diffs[0].message.lower()


def test_string_length_reduction_is_high_risk(validator: SchemaValidator):
    """String length reduction triggers HIGH risk warning."""
    src = TableSchema(
        table_name="t1",
        columns=[
            ColumnMeta(
                name="email",
                data_type="VARCHAR(255)",
                length=255,
                is_nullable=True,
            )
        ],
    )
    tgt = TableSchema(
        table_name="t2",
        columns=[
            ColumnMeta(
                name="email",
                data_type="VARCHAR(100)",
                length=100,
                is_nullable=True,
            )
        ],
    )
    report = validator.validate(src, tgt)
    assert report.is_valid is True
    assert report.has_warnings is True
    diff = report.diffs[0]
    assert diff.status == DiffStatus.WARNING_TRUNCATION
    assert diff.risk_level == "HIGH"
    assert "255" in diff.message and "100" in diff.message


def test_unbounded_text_to_bounded_varchar_is_high_risk(
    validator: SchemaValidator,
):
    """TEXT -> VARCHAR(200) triggers HIGH risk truncation warning."""
    src = TableSchema(
        table_name="t1",
        columns=[
            ColumnMeta(name="content", data_type="TEXT", is_nullable=True)
        ],
    )
    tgt = TableSchema(
        table_name="t2",
        columns=[
            ColumnMeta(
                name="content",
                data_type="VARCHAR(200)",
                length=200,
                is_nullable=True,
            )
        ],
    )
    report = validator.validate(src, tgt)
    assert report.is_valid is True
    assert report.has_warnings is True
    assert report.diffs[0].status == DiffStatus.WARNING_TRUNCATION
    assert report.diffs[0].risk_level == "HIGH"


def test_decimal_scale_reduction_has_warning(validator: SchemaValidator):
    """DECIMAL(10, 4) -> DECIMAL(10, 2) triggers scale loss warning."""
    src = TableSchema(
        table_name="t1",
        columns=[
            ColumnMeta(
                name="price",
                data_type="DECIMAL(10, 4)",
                precision=10,
                scale=4,
                is_nullable=False,
            )
        ],
    )
    tgt = TableSchema(
        table_name="t2",
        columns=[
            ColumnMeta(
                name="price",
                data_type="DECIMAL(10, 2)",
                precision=10,
                scale=2,
                is_nullable=False,
            )
        ],
    )
    report = validator.validate(src, tgt)
    assert report.is_valid is True
    assert report.has_warnings is True
    assert report.diffs[0].status == DiffStatus.WARNING_TRUNCATION
    assert report.diffs[0].risk_level == "MEDIUM"


def test_datetime_to_date_loss_warning(validator: SchemaValidator):
    """TIMESTAMP -> DATE triggers time component drop warning."""
    src = TableSchema(
        table_name="t1",
        columns=[
            ColumnMeta(
                name="logged_at", data_type="TIMESTAMP", is_nullable=False
            )
        ],
    )
    tgt = TableSchema(
        table_name="t2",
        columns=[
            ColumnMeta(
                name="logged_at", data_type="DATE", is_nullable=False
            )
        ],
    )
    report = validator.validate(src, tgt)
    assert report.is_valid is True
    assert report.has_warnings is True
    assert report.diffs[0].status == DiffStatus.WARNING_TRUNCATION
    assert "time component" in report.diffs[0].message.lower()


def test_datetime_to_mssql_legacy_datetime_warning(validator: SchemaValidator):
    """TIMESTAMP -> legacy DATETIME triggers 3.33ms rounding warning."""
    src = TableSchema(
        table_name="t1",
        columns=[
            ColumnMeta(name="ts", data_type="DATETIME2", is_nullable=False)
        ],
    )
    tgt = TableSchema(
        table_name="t2",
        columns=[
            ColumnMeta(
                name="ts",
                data_type="DATETIME",
                raw_type="DATETIME",
                is_nullable=False,
            )
        ],
    )
    report = validator.validate(src, tgt)
    assert report.is_valid is True
    assert report.has_warnings is True
    assert report.diffs[0].status == DiffStatus.WARNING_TRUNCATION
    assert "3.33ms" in report.diffs[0].message


def test_incompatible_types_produce_blocking_error(validator: SchemaValidator):
    """Incompatible conversion (VARCHAR -> INTEGER) triggers BLOCKING."""
    src = TableSchema(
        table_name="t1",
        columns=[
            ColumnMeta(
                name="code",
                data_type="VARCHAR(50)",
                length=50,
                is_nullable=False,
            )
        ],
    )
    tgt = TableSchema(
        table_name="t2",
        columns=[
            ColumnMeta(name="code", data_type="INTEGER", is_nullable=False)
        ],
    )
    report = validator.validate(src, tgt)
    assert report.is_valid is False
    assert report.has_blocking_errors is True
    assert report.diffs[0].status == DiffStatus.INCOMPATIBLE
    assert report.diffs[0].risk_level == "BLOCKING"


# ---------------------------------------------------------------------------
# Tier 3: Structural Diff & Nullability Tests
# ---------------------------------------------------------------------------

def test_missing_column_in_target_warns(validator: SchemaValidator):
    """Column present in source but missing in target generates warning."""
    src = TableSchema(
        table_name="t1",
        columns=[
            ColumnMeta(name="id", data_type="INT", is_nullable=False),
            ColumnMeta(
                name="extra_info", data_type="VARCHAR(100)", is_nullable=True
            ),
        ],
    )
    tgt = TableSchema(
        table_name="t2",
        columns=[ColumnMeta(name="id", data_type="INT", is_nullable=False)],
    )
    report = validator.validate(src, tgt)
    assert report.is_valid is True
    assert report.has_warnings is True
    missing_diff = next(
        d for d in report.diffs if d.status == DiffStatus.MISSING_IN_TARGET
    )
    assert missing_diff.source_name == "extra_info"
    assert "dropped" in missing_diff.message.lower()


def test_missing_non_null_column_in_source_is_blocking(
    validator: SchemaValidator,
):
    """Column in target with NOT NULL and no default is BLOCKING."""
    src = TableSchema(
        table_name="t1",
        columns=[ColumnMeta(name="id", data_type="INT", is_nullable=False)],
    )
    tgt = TableSchema(
        table_name="t2",
        columns=[
            ColumnMeta(name="id", data_type="INT", is_nullable=False),
            ColumnMeta(
                name="required_tenant_id",
                data_type="INT",
                is_nullable=False,
                default=None,
            ),
        ],
    )
    report = validator.validate(src, tgt)
    assert report.is_valid is False
    assert report.has_blocking_errors is True
    blocking_diff = next(
        d for d in report.diffs if d.status == DiffStatus.MISSING_IN_SOURCE
    )
    assert blocking_diff.risk_level == "BLOCKING"
    assert blocking_diff.target_name == "required_tenant_id"


def test_missing_nullable_column_in_source_is_non_blocking(
    validator: SchemaValidator,
):
    """Column in target that is nullable is non-blocking INFO."""
    src = TableSchema(
        table_name="t1",
        columns=[ColumnMeta(name="id", data_type="INT", is_nullable=False)],
    )
    tgt = TableSchema(
        table_name="t2",
        columns=[
            ColumnMeta(name="id", data_type="INT", is_nullable=False),
            ColumnMeta(
                name="optional_notes",
                data_type="VARCHAR(200)",
                is_nullable=True,
            ),
        ],
    )
    report = validator.validate(src, tgt)
    assert report.is_valid is True
    assert report.has_blocking_errors is False
    info_diff = next(
        d for d in report.diffs if d.status == DiffStatus.MISSING_IN_SOURCE
    )
    assert info_diff.risk_level == "NONE"


def test_nullability_conflict_generates_warning(validator: SchemaValidator):
    """Source column nullable and target NOT NULL produces warning."""
    src = TableSchema(
        table_name="t1",
        columns=[
            ColumnMeta(
                name="description", data_type="VARCHAR(100)", is_nullable=True
            )
        ],
    )
    tgt = TableSchema(
        table_name="t2",
        columns=[
            ColumnMeta(
                name="description", data_type="VARCHAR(100)", is_nullable=False
            )
        ],
    )
    report = validator.validate(src, tgt)
    assert report.is_valid is True
    assert report.has_warnings is True
    assert report.diffs[0].status == DiffStatus.WARNING_TRUNCATION
    assert report.diffs[0].risk_level == "MEDIUM"
    assert "nullability conflict" in report.diffs[0].message.lower()


def test_custom_column_mapping(validator: SchemaValidator):
    """Custom mapping maps source columns to different target names."""
    src = TableSchema(
        table_name="customers",
        columns=[
            ColumnMeta(name="cust_id", data_type="INTEGER", is_nullable=False),
            ColumnMeta(
                name="full_nm",
                data_type="VARCHAR(100)",
                length=100,
                is_nullable=False,
            ),
        ],
    )
    tgt = TableSchema(
        table_name="clients",
        columns=[
            ColumnMeta(name="id", data_type="BIGINT", is_nullable=False),
            ColumnMeta(
                name="client_name",
                data_type="VARCHAR(150)",
                length=150,
                is_nullable=False,
            ),
        ],
    )
    mapping = {"cust_id": "id", "full_nm": "client_name"}
    report = validator.validate(src, tgt, column_mapping=mapping)
    assert report.is_valid is True
    assert report.matched_columns == 2
    assert report.has_blocking_errors is False
    assert len(report.diffs) == 2
    assert report.diffs[0].source_name == "cust_id"
    assert report.diffs[0].target_name == "id"
    assert report.diffs[1].source_name == "full_nm"
    assert report.diffs[1].target_name == "client_name"


def test_coercible_json_to_string_and_uuid(validator: SchemaValidator):
    """JSON and UUID columns coerce safely to STRING targets."""
    src = TableSchema(
        table_name="t1",
        columns=[
            ColumnMeta(name="details", data_type="JSON", is_nullable=True),
            ColumnMeta(name="guid", data_type="UUID", is_nullable=False),
        ],
    )
    tgt = TableSchema(
        table_name="t2",
        columns=[
            ColumnMeta(
                name="details", data_type="NVARCHAR(MAX)", is_nullable=True
            ),
            ColumnMeta(
                name="guid",
                data_type="VARCHAR(36)",
                length=36,
                is_nullable=False,
            ),
        ],
    )
    report = validator.validate(src, tgt)
    assert report.is_valid is True
    assert report.has_blocking_errors is False
    assert report.diffs[0].status == DiffStatus.COMPATIBLE
    assert report.diffs[1].status == DiffStatus.COMPATIBLE


def test_binary_truncation_warning(validator: SchemaValidator):
    """VARBINARY(500) -> VARBINARY(100) triggers truncation warning."""
    src = TableSchema(
        table_name="t1",
        columns=[
            ColumnMeta(
                name="blob_col",
                data_type="VARBINARY(500)",
                length=500,
                is_nullable=True,
            )
        ],
    )
    tgt = TableSchema(
        table_name="t2",
        columns=[
            ColumnMeta(
                name="blob_col",
                data_type="VARBINARY(100)",
                length=100,
                is_nullable=True,
            )
        ],
    )
    report = validator.validate(src, tgt)
    assert report.is_valid is True
    assert report.has_warnings is True
    diff = report.diffs[0]
    assert diff.status == DiffStatus.WARNING_TRUNCATION
    assert diff.risk_level == "HIGH"


def test_float_narrowing_precision_warning(validator: SchemaValidator):
    """DOUBLE PRECISION -> REAL triggers float narrowing warning."""
    src = TableSchema(
        table_name="t1",
        columns=[
            ColumnMeta(
                name="reading",
                data_type="DOUBLE PRECISION",
                is_nullable=False,
            )
        ],
    )
    tgt = TableSchema(
        table_name="t2",
        columns=[
            ColumnMeta(name="reading", data_type="REAL", is_nullable=False)
        ],
    )
    report = validator.validate(src, tgt)
    assert report.is_valid is True
    assert report.has_warnings is True
    diff = report.diffs[0]
    assert diff.status == DiffStatus.WARNING_TRUNCATION
    assert diff.risk_level == "MEDIUM"


def test_uuid_to_short_string_triggers_warning(validator: SchemaValidator):
    """UUID -> VARCHAR(20) (< 36 characters) triggers truncation warning."""
    src = TableSchema(
        table_name="t1",
        columns=[
            ColumnMeta(name="token_id", data_type="UUID", is_nullable=False)
        ],
    )
    tgt = TableSchema(
        table_name="t2",
        columns=[
            ColumnMeta(
                name="token_id",
                data_type="VARCHAR(20)",
                length=20,
                is_nullable=False,
            )
        ],
    )
    report = validator.validate(src, tgt)
    assert report.is_valid is True
    assert report.has_warnings is True
    diff = report.diffs[0]
    assert diff.status == DiffStatus.WARNING_TRUNCATION
    assert diff.risk_level == "HIGH"
    assert "36" in diff.message


def test_decimal_integer_digits_overflow_risk(validator: SchemaValidator):
    """DECIMAL(10, 2) -> DECIMAL(6, 2) triggers HIGH risk."""
    src = TableSchema(
        table_name="t1",
        columns=[
            ColumnMeta(
                name="amt",
                data_type="DECIMAL(10, 2)",
                precision=10,
                scale=2,
                is_nullable=False,
            )
        ],
    )
    tgt = TableSchema(
        table_name="t2",
        columns=[
            ColumnMeta(
                name="amt",
                data_type="DECIMAL(6, 2)",
                precision=6,
                scale=2,
                is_nullable=False,
            )
        ],
    )
    report = validator.validate(src, tgt)
    assert report.is_valid is True
    assert report.has_warnings is True
    diff = report.diffs[0]
    assert diff.status == DiffStatus.WARNING_TRUNCATION
    assert diff.risk_level == "HIGH"
    assert "overflow risk" in diff.message.lower()


def test_validation_report_stats_and_summary(validator: SchemaValidator):
    """Validation report correctly summarizes matched, total, and status."""
    src = TableSchema(
        table_name="orders",
        columns=[
            ColumnMeta(name="id", data_type="BIGINT", is_nullable=False),
            ColumnMeta(
                name="title",
                data_type="VARCHAR(100)",
                length=100,
                is_nullable=False,
            ),
            ColumnMeta(name="dropped_col", data_type="TEXT", is_nullable=True),
        ],
    )
    tgt = TableSchema(
        table_name="orders_archive",
        columns=[
            ColumnMeta(name="id", data_type="BIGINT", is_nullable=False),
            ColumnMeta(
                name="title",
                data_type="VARCHAR(100)",
                length=100,
                is_nullable=False,
            ),
        ],
    )
    report = validator.validate(src, tgt)
    assert report.total_columns_source == 3
    assert report.total_columns_target == 2
    assert report.matched_columns == 2
    assert report.is_valid is True
    assert report.has_warnings is True
    assert "Validation PASSED" in report.summary
    assert "warning(s) detected" in report.summary
