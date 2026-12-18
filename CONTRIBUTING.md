# Contributing to `db-data-migrator`

Thank you for your interest in contributing to **DB Data Migrator**!

## Development Setup

1. **Fork & clone the repository:**
   ```bash
   git clone https://github.com/tomas0622/db-data-migrator.git
   cd db-data-migrator
   ```

2. **Create a virtual environment and install dependencies:**
   ```bash
   python -m venv .venv
   # Windows:
   .venv\Scripts\activate
   # Linux/macOS:
   source .venv/bin/activate

   pip install -r requirements.txt
   ```

## Quality & Security Checks

Before opening a Pull Request, run the full verification suite:

```powershell
python -m pytest tests/
python -m flake8 src/ tests/ build_exe.py
python -m mypy src/ build_exe.py
```

## Guidelines

1. Create a feature or fix branch from `main` (e.g., `feat/mysql-adapter`, `fix/schema-diff`).
2. Respect the **Zero-Credential Persistence** architecture (never write passwords or connection secrets to disk or logs).
3. Add unit tests for new adapters, validators, or API routes.
4. Ensure no build artifacts (`build/`, `dist/`, `.mypy_cache/`, `.coverage`) or `.env` files are committed.
