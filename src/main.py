"""Main application entrypoint and CLI launcher for DB Data Migrator."""

from contextlib import asynccontextmanager
import logging
import os
from pathlib import Path
import socket
import sys
import threading
import time
from typing import Any, AsyncIterator, Optional, Union
import webbrowser

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, HTMLResponse
from fastapi.staticfiles import StaticFiles
import uvicorn

from src.api.routes import api_router

logger = logging.getLogger("db_data_migrator")


def get_resource_path(relative_path: Union[str, Path]) -> Path:
    """Resolve absolute path for local development and PyInstaller bundles."""
    rel = Path(relative_path)
    # PyInstaller creates a temporary folder and stores path in _MEIPASS
    if hasattr(sys, "_MEIPASS"):
        meipass = Path(sys._MEIPASS)
        cand1 = meipass / rel
        if cand1.exists():
            return cand1
        cand2 = meipass / "src" / rel
        if cand2.exists():
            return cand2
        return cand1

    # Local development resolution
    current_dir = Path(__file__).resolve().parent
    cand1 = current_dir / rel
    if cand1.exists():
        return cand1
    cand2 = current_dir.parent / rel
    if cand2.exists():
        return cand2
    return cand1


def find_available_port(
    start_port: int = 8000, max_attempts: int = 100
) -> int:
    """Scan sequentially starting at start_port to find unbound local port."""
    for port in range(start_port, start_port + max_attempts):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            # On Windows, DO NOT set SO_REUSEADDR because Winsock allows
            # binding to ports in LISTEN state, causing Uvicorn to
            # subsequently crash with WinError 10048.
            if not sys.platform.startswith("win"):
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                sock.bind(("127.0.0.1", port))
                return port
            except OSError:
                continue
    return start_port


def launch_browser(url: str, delay_seconds: float = 0.8) -> None:
    """Launch user default web browser after server initializes."""
    def _open() -> None:
        time.sleep(delay_seconds)
        try:
            webbrowser.open(url)
        except Exception as exc:
            logger.warning("Auto-launch browser failed: %s", exc)

    thread = threading.Thread(
        target=_open,
        name="browser-launcher",
        daemon=True,
    )
    thread.start()


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """FastAPI lifespan managing startup and shutdown operations."""
    yield


def create_app() -> FastAPI:
    """Instantiate and configure the FastAPI application."""
    app_instance = FastAPI(
        title="DB Data Migrator",
        description=(
            "High-performance, memory-bounded database data migration "
            "platform."
        ),
        version="1.0.0",
        lifespan=lifespan,
    )

    app_instance.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    # Include REST and SSE API endpoints
    app_instance.include_router(api_router)

    # Static UI assets mounting
    web_dir = get_resource_path("web")
    if web_dir.exists():
        app_instance.mount(
            "/static",
            StaticFiles(directory=str(web_dir)),
            name="static",
        )

    # Serve Single Page Application UI at root /
    @app_instance.get("/", response_class=HTMLResponse)
    def serve_ui() -> Any:
        index_path = get_resource_path("web/index.html")
        if index_path.exists():
            return FileResponse(str(index_path), media_type="text/html")
        fallback_html = (
            "<!doctype html><html><head><title>DB Data Migrator</title>"
            "</head><body><h1>DB Data Migrator</h1><p>UI asset index.html "
            "not found.</p></body></html>"
        )
        return HTMLResponse(fallback_html)

    return app_instance


app = create_app()


def run_server(
    port: Optional[int] = None, open_browser_window: bool = True
) -> None:
    """Run local uvicorn web server on available port."""
    selected_port = port if port is not None else find_available_port(8000)
    url = f"http://127.0.0.1:{selected_port}"

    if open_browser_window and not os.environ.get("NO_BROWSER"):
        launch_browser(url)

    print(f"Starting DB Data Migrator server at {url}")
    try:
        uvicorn.run(
            app, host="127.0.0.1", port=selected_port, log_level="info"
        )
    except OSError as exc:
        if port is None:
            fallback_port = find_available_port(selected_port + 1)
            fallback_url = f"http://127.0.0.1:{fallback_port}"
            print(
                f"Port {selected_port} in use. "
                f"Retrying on port {fallback_url}..."
            )
            if open_browser_window and not os.environ.get("NO_BROWSER"):
                launch_browser(fallback_url)
            uvicorn.run(
                app, host="127.0.0.1", port=fallback_port, log_level="info"
            )
        else:
            raise exc


if __name__ == "__main__":
    import multiprocessing

    multiprocessing.freeze_support()

    try:
        run_server()
    except Exception as exc:
        print(f"\n[FATAL ERROR] Server terminated: {exc}", file=sys.stderr)
        import traceback

        traceback.print_exc()
        if getattr(sys, "frozen", False):
            input("\nPress Enter to exit...")
