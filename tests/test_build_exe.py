"""Unit and functional tests for the PyInstaller build script."""

from pathlib import Path
import sys

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import build_exe  # noqa: E402


def test_check_prerequisites():
    """Verify that all files and PyInstaller prerequisites pass."""
    success, issues = build_exe.check_prerequisites()
    assert success is True, f"Prerequisite check failed: {issues}"
    assert len(issues) == 0


def test_build_pyinstaller_args_format():
    """Verify generated arguments match required PyInstaller configuration."""
    sep = ";" if sys.platform.startswith("win") else ":"
    args = build_exe.build_pyinstaller_args(sep=sep, onefile=True)

    # Core flags
    assert "--name" in args
    assert "db-data-migrator" in args
    assert "--clean" in args
    assert "--noconfirm" in args
    assert "--onefile" in args

    # Asset bundling
    assert "--add-data" in args
    assert f"src/web{sep}src/web" in args
    assert f"src/web{sep}web" in args

    # Hidden imports
    for hidden in build_exe.HIDDEN_IMPORTS:
        assert "--hidden-import" in args
        assert hidden in args

    # Collected packages
    for pkg in build_exe.COLLECTED_PACKAGES:
        assert "--collect-all" in args
        assert pkg in args

    # Entry point
    assert str(build_exe.ENTRY_POINT) in args


def test_build_pyinstaller_args_onedir():
    """Verify --onedir mode omits --onefile."""
    args = build_exe.build_pyinstaller_args(onefile=False)
    assert "--onefile" not in args


def test_execute_build_dry_run(capsys):
    """Verify execute_build with dry_run=True succeeds and prints command."""
    code = build_exe.execute_build(dry_run=True, onefile=True)
    assert code == 0
    captured = capsys.readouterr()
    assert "PyInstaller" in captured.out
    assert "db-data-migrator" in captured.out


def test_parse_args_dry_run(monkeypatch):
    """Verify argument parsing for --dry-run."""
    monkeypatch.setattr(sys, "argv", ["build_exe.py", "--dry-run"])
    args = build_exe.parse_args()
    assert args.dry_run is True
    assert args.build is False


def test_parse_args_build(monkeypatch):
    """Verify argument parsing for --build."""
    monkeypatch.setattr(sys, "argv", ["build_exe.py", "--build"])
    args = build_exe.parse_args()
    assert args.dry_run is False
    assert args.build is True


def test_parse_args_mutually_exclusive_error(monkeypatch):
    """Verify error when both --dry-run and --build are passed."""
    monkeypatch.setattr(
        sys, "argv", ["build_exe.py", "--dry-run", "--build"]
    )
    with pytest.raises(SystemExit) as exc:
        build_exe.main()
    assert exc.value.code == 2
