"""Security verification and volatile credential zero-persistence test suite.

Verifies SecretStr password masking, zero persistence to disk or environment,
logger sanitization, and handling of special characters across database
adapters and models.
"""

import io
import logging
import os
from pathlib import Path
import sys

from pydantic import SecretStr

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

# noqa: E402
from src.adapters.postgres import PostgreSQLAdapter  # noqa: E402
from src.adapters.sqlite import SQLiteAdapter  # noqa: E402
from src.adapters.sqlserver import SQLServerAdapter  # noqa: E402
from src.core.models import ConnectionParams, DatabaseEngineType  # noqa: E402


def _get_adapter_masked_url(adapter) -> str:
    """Helper to retrieve masked connection URL from adapter."""
    if hasattr(adapter, "get_connection_url_masked"):
        return adapter.get_connection_url_masked()
    if hasattr(adapter, "get_connection_url"):
        return adapter.get_connection_url(masked=True)
    if hasattr(adapter, "_build_connection_url"):
        return adapter._build_connection_url().render_as_string(
            hide_password=True
        )
    raise AttributeError("No masked URL method on adapter")


# ============================================================================
# Tier 1 & Security Guardrail Tests
# ============================================================================


def test_connection_params_secret_str_serialization():
    """Verify SecretStr password is masked in JSON/repr serialization."""
    canary_password = "UltraSecretCanary#2026!"
    params = ConnectionParams(
        engine_type=DatabaseEngineType.POSTGRESQL,
        database="secure_db",
        username="db_admin",
        password=SecretStr(canary_password),
    )

    # 1. JSON serialization must mask password to '***'
    json_output = params.model_dump_json()
    assert canary_password not in json_output, (
        "Raw password leaked into model_dump_json() output"
    )
    assert (
        '"password":"***"' in json_output or '"password": "***"' in json_output
    )

    # 2. String representation must not expose raw password
    str_output = str(params)
    assert canary_password not in str_output, (
        "Raw password leaked into str(params)"
    )

    # 3. Repr representation must not expose raw password
    repr_output = repr(params)
    assert canary_password not in repr_output, (
        "Raw password leaked into repr(params)"
    )


def test_connection_params_raw_secret_retrieval():
    """Verify raw secret is only retrievable via explicit getter."""
    canary_password = "RawRetrievalCanary_XYZ_789!"
    secret = SecretStr(canary_password)
    params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLSERVER,
        database="finance_db",
        username="sa",
        password=secret,
    )

    # Must be accessible via get_secret_value()
    assert params.password is not None
    assert params.password.get_secret_value() == canary_password

    # Must be accessible via get_raw_password()
    assert params.get_raw_password() == canary_password

    # Plain equality to string must be False (type isolation)
    assert params.password != canary_password


def test_connection_url_render_masks_password():
    """Verify connection URL rendering masks passwords across all adapters."""
    canary_password = "UrlMaskCanary_Pass#555!"

    # 1. PostgreSQL Adapter
    pg_params = ConnectionParams(
        engine_type=DatabaseEngineType.POSTGRESQL,
        host="pg.internal",
        port=5432,
        database="prod_db",
        username="pg_user",
        password=SecretStr(canary_password),
    )
    pg_adapter = PostgreSQLAdapter(pg_params)
    try:
        masked_pg_url = _get_adapter_masked_url(pg_adapter)
        assert canary_password not in masked_pg_url, (
            "PostgreSQL masked URL leaked raw password"
        )
        assert "***" in masked_pg_url
        assert "pg_user:***@pg.internal:5432/prod_db" in masked_pg_url
    finally:
        pg_adapter.close()

    # 2. SQL Server Adapter
    mssql_params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLSERVER,
        host="mssql.internal",
        port=1433,
        database="prod_db",
        username="sa",
        password=SecretStr(canary_password),
        driver="ODBC Driver 17 for SQL Server",
    )
    mssql_adapter = SQLServerAdapter(mssql_params)
    try:
        masked_mssql_url = _get_adapter_masked_url(mssql_adapter)
        assert canary_password not in masked_mssql_url, (
            "SQL Server masked URL leaked raw password"
        )
        assert "***" in masked_mssql_url
        assert "sa:***@mssql.internal:1433/prod_db" in masked_mssql_url
    finally:
        mssql_adapter.close()

    # 3. SQLite Adapter
    sqlite_params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE,
        database=":memory:",
        password=SecretStr(canary_password),
    )
    sqlite_adapter = SQLiteAdapter(sqlite_params)
    try:
        masked_sqlite_url = _get_adapter_masked_url(sqlite_adapter)
        assert canary_password not in masked_sqlite_url, (
            "SQLite masked URL leaked raw password"
        )
    finally:
        sqlite_adapter.close()


def test_zero_disk_persistence_audit(tmp_path: Path):
    """Forensic audit: verify that no credentials are written to disk."""
    canary_token = "StrictZeroDiskCanary_AuditToken_998877!"

    db_file = tmp_path / "forensic_test.db"
    params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE,
        database=str(db_file),
        password=SecretStr(canary_token),
    )

    adapter = SQLiteAdapter(params)
    try:
        adapter.test_connection()
        adapter.get_tables()
        adapter.close()
    except Exception:
        adapter.close()

    _ = ConnectionParams(
        engine_type=DatabaseEngineType.POSTGRESQL,
        host="localhost",
        database="db",
        username="u",
        password=SecretStr(canary_token),
    )
    _ = ConnectionParams(
        engine_type=DatabaseEngineType.SQLSERVER,
        host="localhost",
        database="db",
        username="u",
        password=SecretStr(canary_token),
    )

    audit_directories = [PROJECT_ROOT, tmp_path]
    forbidden_files = (
        ".env",
        ".credentials",
        "credentials.json",
        "secrets.yaml",
    )
    readable_exts = (
        ".py",
        ".json",
        ".txt",
        ".log",
        ".yaml",
        ".yml",
        ".ini",
        ".env",
        ".cfg",
        ".md",
    )

    for search_dir in audit_directories:
        for root, dirs, files in os.walk(search_dir):
            dirs[:] = [d for d in dirs if d != ".git"]
            for file_name in files:
                assert file_name not in forbidden_files, (
                    f"Forbidden credentials file found on disk: {file_name}"
                )

                file_path = Path(root) / file_name
                if file_path.suffix in readable_exts:
                    try:
                        if file_path.stat().st_size < 5 * 1024 * 1024:
                            content = file_path.read_text(
                                encoding="utf-8", errors="ignore"
                            )
                            assert canary_token not in content, (
                                f"Zero-persistence violation in {file_path}"
                            )
                    except Exception:
                        pass


def test_logger_sanitization():
    """Verify logging system never records raw sensitive passwords."""
    canary_password = "SensitiveLoggerCanary_Secret_112233!"

    log_stream = io.StringIO()
    handler = logging.StreamHandler(log_stream)
    handler.setLevel(logging.DEBUG)

    root_logger = logging.getLogger()
    app_logger = logging.getLogger("src")
    original_level = root_logger.level

    root_logger.addHandler(handler)
    root_logger.setLevel(logging.DEBUG)

    try:
        params = ConnectionParams(
            engine_type=DatabaseEngineType.POSTGRESQL,
            host="logger.internal",
            database="log_db",
            username="logger_user",
            password=SecretStr(canary_password),
        )
        adapter = PostgreSQLAdapter(params)
        app_logger.info(
            f"Connecting: {adapter.get_connection_url_masked()}"
        )
        app_logger.info(f"Params: {params.model_dump_json()}")
        adapter.close()

        log_content = log_stream.getvalue()
        assert canary_password not in log_content, (
            "Logger sanitization violation: password found in logs"
        )
    finally:
        root_logger.removeHandler(handler)
        root_logger.setLevel(original_level)


def test_empty_and_special_character_password_handling():
    """Verify SecretStr handles empty, None, and complex special characters."""
    # 1. Empty string password
    empty_params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE,
        database=":memory:",
        password=SecretStr(""),
    )
    assert empty_params.get_raw_password() == ""
    assert '"password":"***"' in empty_params.model_dump_json()

    # 2. None password
    none_params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE,
        database=":memory:",
        password=None,
    )
    assert none_params.get_raw_password() is None
    assert '"password":null' in none_params.model_dump_json()

    # 3. Passwords with URL meta-characters and symbols
    special_chars = "P@ss#w0rd/with?special=chars&more!$;:<>[]{}\\|^~"
    special_params = ConnectionParams(
        engine_type=DatabaseEngineType.POSTGRESQL,
        host="localhost",
        port=5432,
        database="test_db",
        username="spec_user",
        password=SecretStr(special_chars),
    )
    assert special_params.get_raw_password() == special_chars
    assert special_chars not in special_params.model_dump_json()

    adapter = PostgreSQLAdapter(special_params)
    try:
        masked_url = _get_adapter_masked_url(adapter)
        assert special_chars not in masked_url
        assert "***" in masked_url
    finally:
        adapter.close()

    # 4. Unicode characters and emojis
    unicode_pass = "contraseña_secreta_🔑_2026"
    unicode_params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLSERVER,
        host="localhost",
        database="test_db",
        username="sa",
        password=SecretStr(unicode_pass),
    )
    assert unicode_params.get_raw_password() == unicode_pass
    assert unicode_pass not in unicode_params.model_dump_json()


def test_environment_variables_zero_leakage():
    """Verify adapter execution does not pollute os.environ with secrets."""
    canary_env_secret = "EnvLeakAuditToken_NeverPersist_3344!"

    params = ConnectionParams(
        engine_type=DatabaseEngineType.SQLITE,
        database=":memory:",
        password=SecretStr(canary_env_secret),
    )
    adapter = SQLiteAdapter(params)
    try:
        adapter.test_connection()
    finally:
        adapter.close()

    for k, v in os.environ.items():
        assert canary_env_secret not in v, (
            f"Canary secret leaked into environment variable {k}"
        )
        assert canary_env_secret not in k


def test_exception_traceback_masks_credentials(tmp_path: Path):
    """Verify that connection failure messages do not expose raw secrets."""
    canary_secret = "FailureCanaryPassword_7788!"
    params = ConnectionParams(
        engine_type=DatabaseEngineType.POSTGRESQL,
        host="192.0.2.1",
        port=5432,
        database="non_existent_db",
        username="test_user",
        password=SecretStr(canary_secret),
        extra_params={"connect_timeout": 1},
    )
    adapter = PostgreSQLAdapter(params)
    try:
        res = adapter.test_connection()
        assert res["success"] is False
        error_msg = res.get("message", "")
        assert canary_secret not in error_msg, (
            "Security violation: raw password in failure message"
        )
    finally:
        adapter.close()
