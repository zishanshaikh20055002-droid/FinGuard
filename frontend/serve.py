"""Serve a same-origin local build via the actual FinGuard ASGI application."""

import time
from datetime import UTC, datetime
from pathlib import Path

from fastapi import Request
from fastapi.staticfiles import StaticFiles

from app.main import app


@app.middleware("http")
async def local_document_timing(request: Request, call_next):
    """Local demo document timing; no financial or intelligence route changes."""
    if request.url.path != "/":
        return await call_next(request)
    received = datetime.now(UTC).isoformat()
    started = time.perf_counter()
    response = await call_next(request)
    response.headers["Content-Security-Policy"] = (
        "default-src 'self'; frame-ancestors 'none'; object-src 'none'; "
        "base-uri 'none'; form-action 'self'; style-src 'self' 'unsafe-inline'"
    )
    response.headers["Server-Timing"] = f"document;dur={(time.perf_counter() - started) * 1000:.3f}"
    response.headers["X-FG-Local-Document-Received"] = received
    return response


app.mount("/", StaticFiles(directory=Path(__file__).parent / "dist", html=True), name="web")
