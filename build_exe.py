"""Standalone PyInstaller build script for DB Data Migrator.

Generates a portable single-file executable bundling FastAPI backend,
Uvicorn server, database adapters, and static web assets.
"""

import argparse
import logging
from pathlib import Path
import subprocess
import sys
from typing import List, Tuple

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] %(levelname)s: %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("build_exe")

# Define target paths
PROJECT_ROOT = Path(__file__).resolve().parent
ENTRY_POINT = PROJECT_ROOT / "src" / "main.py"
WEB_DIR = PROJECT_ROOT / "src" / "web"
DIST_DIR = PROJECT_ROOT / "dist"
BUILD_DIR = PROJECT_ROOT / "build"
BINARY_NAME = "db-data-migrator"

# Hidden imports required for dynamic SQLAlchemy dialects and Uvicorn loops
HIDDEN_IMPORTS: List[str] = [
    "sqlalchemy.dialects.postgresql.psycopg2",
    "sqlalchemy.dialects.mssql.pyodbc",
    "uvicorn.logging",
    "uvicorn.loops.auto",
    "uvicorn.protocols.http.auto",
    "sse_starlette",
    "anyio._backends._asyncio",
]

# Packages to collect completely with binaries and metadata
COLLECTED_PACKAGES: List[str] = [
    "psycopg2",
    "pyodbc",
    "sse_starlette",
]


def check_prerequisites() -> Tuple[bool, List[str]]:
    """Check required files and environment dependencies."""
    issues: List[str] = []

    if not ENTRY_POINT.exists():
        issues.append(f"Entrypoint file missing: {ENTRY_POINT}")

    if not WEB_DIR.exists():
        issues.append(f"Web assets directory missing: {WEB_DIR}")
    else:
        index_html = WEB_DIR / "index.html"
        if not index_html.exists():
            issues.append(f"Web asset index.html missing: {index_html}")

    try:
        import PyInstaller  # noqa: F401
    except ImportError:
        issues.append(
            "PyInstaller is not installed in the current Python environment."
        )

    target_exe = DIST_DIR / f"{BINARY_NAME}.exe"
    if target_exe.exists():
        try:
            with open(target_exe, "a+b"):
                pass
        except OSError:
            issues.append(
                f"Target binary '{target_exe}' is locked by a process. "
                "Please close running instances before rebuilding."
            )

    return (len(issues) == 0, issues)


def build_pyinstaller_args(
    sep: str = ";",
    onefile: bool = True,
) -> List[str]:
    """Assemble CLI arguments for PyInstaller execution."""
    args: List[str] = [
        "--name",
        BINARY_NAME,
        "--clean",
        "--noconfirm",
    ]

    if onefile:
        args.append("--onefile")

    # Add web static asset directories
    args.extend(
        [
            "--add-data",
            f"src/web{sep}src/web",
            "--add-data",
            f"src/web{sep}web",
        ]
    )

    # Add hidden imports
    for hidden in HIDDEN_IMPORTS:
        args.extend(["--hidden-import", hidden])

    # Collect complete packages (binaries + data)
    for pkg in COLLECTED_PACKAGES:
        args.extend(["--collect-all", pkg])

    # Target entry point
    args.append(str(ENTRY_POINT))
    return args


def execute_build(dry_run: bool = False, onefile: bool = True) -> int:
    """Run PyInstaller build or output dry-run configuration."""
    logger.info("Verifying build prerequisites...")
    success, issues = check_prerequisites()
    if not success:
        for issue in issues:
            logger.error("Prerequisite error: %s", issue)
        return 1

    sep = ";" if sys.platform.startswith("win") else ":"
    pyinstaller_args = build_pyinstaller_args(sep=sep, onefile=onefile)
    cmd = [sys.executable, "-m", "PyInstaller"] + pyinstaller_args
    cmd_str = " ".join(f'"{c}"' if " " in c else c for c in cmd)

    target_ext = ".exe" if sys.platform.startswith("win") else ""
    logger.info("Target Binary: dist/%s%s", BINARY_NAME, target_ext)
    logger.info("Entry Point:   %s", ENTRY_POINT)

    if dry_run:
        logger.info("[DRY RUN] PyInstaller command validated successfully:")
        print(cmd_str)
        logger.info(
            "[DRY RUN] All prerequisites satisfied. Exiting without compile."
        )
        return 0

    logger.info("Executing PyInstaller packaging...")
    try:
        proc = subprocess.run(
            cmd,
            cwd=str(PROJECT_ROOT),
            check=True,
        )
        logger.info("PyInstaller completed with exit code %s", proc.returncode)

        target_ext = ".exe" if sys.platform.startswith("win") else ""
        expected_output = DIST_DIR / f"{BINARY_NAME}{target_ext}"
        if expected_output.exists():
            size_mb = expected_output.stat().st_size / (1024 * 1024)
            logger.info(
                "Executable generated successfully: %s (%.2f MB)",
                expected_output,
                size_mb,
            )
            return 0
        else:
            logger.error(
                "Expected output binary not found at %s", expected_output
            )
            return 1
    except subprocess.CalledProcessError as exc:
        logger.error("Build failed with returncode %s", exc.returncode)
        return exc.returncode
    except Exception as exc:
        logger.error("Unexpected error during build: %s", exc)
        return 1


def parse_args() -> argparse.Namespace:
    """Parse CLI arguments."""
    parser = argparse.ArgumentParser(
        description="Build standalone executable for DB Data Migrator."
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print PyInstaller command and check prerequisites.",
    )
    parser.add_argument(
        "--build",
        action="store_true",
        help="Execute full PyInstaller compilation (default action).",
    )
    parser.add_argument(
        "--onedir",
        action="store_true",
        help="Build directory-based bundle instead of single-file executable.",
    )
    return parser.parse_args()


def main() -> None:
    """CLI script entrypoint."""
    args = parse_args()
    if args.dry_run and args.build:
        logger.error(
            "Cannot specify both --dry-run and --build simultaneously"
        )
        sys.exit(2)
    is_dry_run = bool(args.dry_run)
    is_onefile = not bool(args.onedir)
    exit_code = execute_build(dry_run=is_dry_run, onefile=is_onefile)
    sys.exit(exit_code)


if __name__ == "__main__":
    main()
