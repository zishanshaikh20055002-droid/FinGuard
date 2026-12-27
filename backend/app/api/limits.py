"""Per-process admission limits for the small JSON API."""

from threading import BoundedSemaphore

from starlette.responses import JSONResponse

MAX_BYTES = 65536
hash_slots = BoundedSemaphore(2)


class ApiLimits:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or not scope["path"].startswith("/api/v1/"):
            return await self.app(scope, receive, send)

        async def reject(status, code):
            await JSONResponse({"error": {"code": code}}, status_code=status)(scope, receive, send)

        data = bytearray()
        while True:
            event = await receive()
            if event["type"] == "http.disconnect":
                return
            chunk = event.get("body", b"")
            if len(data) + len(chunk) > MAX_BYTES:
                return await reject(413, "body_too_large")
            data.extend(chunk)
            if not event.get("more_body"):
                break
        sent = False

        async def replay():
            nonlocal sent
            if sent:
                return await receive()
            sent = True
            return {"type": "http.request", "body": bytes(data), "more_body": False}

        hashing = (
            scope["path"].rstrip("/") in ("/api/v1/auth/login", "/api/v1/auth/register")
            and scope["method"] == "POST"
        )
        if hashing and not hash_slots.acquire(blocking=False):
            return await reject(429, "authentication_busy")
        try:
            await self.app(scope, replay, send)
        finally:
            if hashing:
                hash_slots.release()
