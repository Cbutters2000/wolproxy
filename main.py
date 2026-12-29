# main.py
# WoL proxy for LM Studio / local LLM backends.
#
# Wakes the backend host with a magic packet when a new request arrives,
# waits for it to answer, then forwards the request (streaming supported).
# While a request/stream is in flight, a background loop sends periodic
# fire-and-forget magic packets, so if the Windows host falls asleep on its
# input-idle timer mid-generation, the next packet wakes it and generation
# resumes. When nothing is in flight and activity is stale, poking stops
# and the host sleeps normally.

import asyncio
import hmac
import logging
import os
import sys
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
import httpx
from wakeonlan import send_magic_packet

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger("wolproxy")

TARGET_MAC = os.getenv("LM_STUDIO_MAC")
TARGET_IP = os.getenv("LM_STUDIO_IP")
TARGET_PORT = os.getenv("LM_STUDIO_PORT", "1234")

if not TARGET_MAC or not TARGET_IP:
    logger.error(
        "Missing required env: LM_STUDIO_MAC=%r LM_STUDIO_IP=%r "
        "(LM_STUDIO_PORT defaults to %s)",
        TARGET_MAC, TARGET_IP, TARGET_PORT,
    )
    sys.exit(1)

# Auth: comma/whitespace-separated allowlist (PROXY_API_KEYS, or the
# singular PROXY_API_KEY). Fail closed -- an unauthenticated proxy on the
# internet is a free wake/forward oracle, so refuse to start without one.
_raw_keys = os.getenv("PROXY_API_KEYS", "") or os.getenv("PROXY_API_KEY", "")
PROXY_API_KEYS = [k.strip() for k in _raw_keys.replace(",", " ").split() if k.strip()]
if not PROXY_API_KEYS:
    logger.error(
        "Missing required env: PROXY_API_KEYS (comma-separated allowlist of "
        "Bearer tokens). Refusing to start unauthenticated."
    )
    sys.exit(1)

TARGET_URL = f"http://{TARGET_IP}:{TARGET_PORT}"
WAKE_TIMEOUT = float(os.getenv("WAKE_TIMEOUT", "180"))
REQUEST_TIMEOUT = float(os.getenv("REQUEST_TIMEOUT", "600"))
STREAM_IDLE_TIMEOUT = float(os.getenv("STREAM_IDLE_TIMEOUT", "300"))
KEEPALIVE_INTERVAL = float(os.getenv("KEEPALIVE_INTERVAL", "180"))
KEEPALIVE_CHECK_INTERVAL = float(os.getenv("KEEPALIVE_CHECK_INTERVAL", "30"))
KEEPALIVE_IDLE_GRACE = float(os.getenv("KEEPALIVE_IDLE_GRACE", "120"))

HOP_BY_HOP = {
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
    "te", "trailers", "transfer-encoding", "upgrade", "content-length",
}

# Read timeout is per-read (idle), not total: a long generation that keeps
# producing bytes must not be cut off by a fixed overall deadline.
client = httpx.AsyncClient(
    timeout=httpx.Timeout(
        connect=10.0,
        read=STREAM_IDLE_TIMEOUT,
        write=60.0,
        pool=10.0,
    )
)

# Shared state. All timestamps are time.monotonic() so wall-clock jumps
# (NTP, etc.) can't make the keepalive misbehave.
_state_lock = asyncio.Lock()
in_flight = 0
last_activity = 0.0   # last request start / last byte forwarded
last_wol = 0.0        # last magic packet sent
last_backend_ok = 0.0  # last time /v1/models answered acceptably
_wake_lock = asyncio.Lock()


def clean_headers(headers) -> dict:
    return {
        k: v for k, v in headers.items()
        if k.lower() not in HOP_BY_HOP and k.lower() != "host"
        # Never forward the proxy's own credential to the LAN backend.
        and k.lower() not in ("authorization", "x-api-key")
    }


def _client_token(request: Request) -> str | None:
    auth = request.headers.get("authorization", "")
    if auth[:7].lower() == "bearer ":
        return auth[7:].strip()
    key = request.headers.get("x-api-key", "").strip()
    return key or None


def is_authorized(request: Request) -> bool:
    """Constant-time check against the allowlist. Never logs the token."""
    token = _client_token(request)
    if not token:
        return False
    return any(hmac.compare_digest(token, allowed) for allowed in PROXY_API_KEYS)


async def _set_activity() -> None:
    global last_activity
    async with _state_lock:
        last_activity = time.monotonic()


async def _send_wol(reason: str) -> None:
    """Send a magic packet. Fire-and-forget; failures are logged only."""
    global last_wol
    if not TARGET_MAC:
        return
    async with _state_lock:
        last_wol = time.monotonic()
    try:
        send_magic_packet(TARGET_MAC)
        logger.info("WoL sent (%s) to %s", reason, TARGET_MAC)
    except Exception:
        logger.exception("WoL Error (%s) for %s", reason, TARGET_MAC)


async def ensure_backend() -> bool:
    """Single-flight wake: concurrent callers share one wake-wait."""
    global last_backend_ok
    async with _wake_lock:
        # Just verified recently -- skip re-waking / re-polling.
        if time.monotonic() - last_backend_ok < 10.0:
            return True
        await _send_wol("initial request")
        deadline = time.monotonic() + WAKE_TIMEOUT
        while time.monotonic() < deadline:
            try:
                # Poll with the first allowlisted key (the backend is
                # assumed to accept allowlisted keys, like the proxy).
                poll_headers = (
                    {"Authorization": f"Bearer {PROXY_API_KEYS[0]}"}
                    if PROXY_API_KEYS else {}
                )
                r = await client.get(f"{TARGET_URL}/v1/models", headers=poll_headers)
                if r.status_code < 500:
                    last_backend_ok = time.monotonic()
                    logger.info("Backend up at %s", TARGET_URL)
                    return True
            except httpx.RequestError:
                pass
            await asyncio.sleep(2)
        logger.error("Backend did not come up within %.0fs", WAKE_TIMEOUT)
        return False


async def keepalive_loop() -> None:
    """Poke the host while a request/stream is active; stop when idle."""
    while True:
        await asyncio.sleep(KEEPALIVE_CHECK_INTERVAL)
        async with _state_lock:
            active = in_flight > 0 or (
                last_activity and time.monotonic() - last_activity <= KEEPALIVE_IDLE_GRACE
            )
            due = time.monotonic() - last_wol >= KEEPALIVE_INTERVAL
        if active and due:
            await _send_wol("keepalive (in-flight or recent activity)")
        elif active:
            logger.debug("Keepalive: active, next poke due in %.0fs",
                         KEEPALIVE_INTERVAL - (time.monotonic() - last_wol))


@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(keepalive_loop())
    logger.info(
        "wolproxy starting: target=%s wake_timeout=%.0fs keepalive=%.0fs "
        "(check %.0fs, grace %.0fs) auth_keys=%d",
        TARGET_URL, WAKE_TIMEOUT, KEEPALIVE_INTERVAL,
        KEEPALIVE_CHECK_INTERVAL, KEEPALIVE_IDLE_GRACE, len(PROXY_API_KEYS),
    )
    yield
    task.cancel()


app = FastAPI(lifespan=lifespan)


@app.get("/health")
async def health():
    async with _state_lock:
        return JSONResponse({
            "status": "ok",
            "target": TARGET_URL,
            "in_flight": in_flight,
            "seconds_since_activity": (
                round(time.monotonic() - last_activity, 1) if last_activity else None
            ),
            "seconds_since_wol": (
                round(time.monotonic() - last_wol, 1) if last_wol else None
            ),
        })


@app.api_route("/{path:path}", methods=["GET", "POST", "PUT", "DELETE", "OPTIONS", "PATCH"])
async def proxy(request: Request, path: str):
    # Auth FIRST: before in_flight, activity, and any WoL. A bad/missing
    # token must never wake the backend or touch the backend. Direct
    # connection (plain DNS, no reverse proxy), so request.client.host is
    # the real source IP -- never trust X-Forwarded-For here.
    if not is_authorized(request):
        client_ip = request.client.host if request.client else "unknown"
        had_token = bool(_client_token(request))
        logger.warning(
            "AUTH DENIED ip=%s method=%s path=%s%s had_token=%s",
            client_ip, request.method, path,
            f"?{request.url.query}" if request.url.query else "",
            had_token,
        )
        return Response(
            content="Unauthorized", status_code=401,
            headers={"WWW-Authenticate": "Bearer"},
        )

    global in_flight
    async with _state_lock:
        in_flight += 1
        last_activity = time.monotonic()

    def release():
        global in_flight
        # Synchronous decrement via a task-safe path: callers that return a
        # StreamingResponse use this from the generator's finally block.
        in_flight -= 1

    try:
        if not await ensure_backend():
            release()
            return Response(
                content="Proxy Error: LM Studio did not come up after WoL",
                status_code=502,
            )

        clean_path = path.lstrip("/")
        url = f"{TARGET_URL}/{clean_path}" if clean_path else TARGET_URL
        if request.url.query:
            url = f"{url}?{request.url.query}"

        body = await request.body()
        # Forward the same (already verified) token upstream: the backend
        # is assumed to accept the allowlisted keys just like the proxy.
        headers = clean_headers(request.headers)
        token = _client_token(request)
        if token:
            headers["Authorization"] = f"Bearer {token}"

        try:
            req = client.build_request(
                method=request.method, url=url, content=body, headers=headers,
            )
            response = await client.send(req, stream=True)
        except httpx.RequestError as e:
            release()
            return Response(content=f"Proxy Error: {e}", status_code=502)

        resp_headers = clean_headers(response.headers)
        content_type = response.headers.get("content-type", "")

        is_stream = (
            "text/event-stream" in content_type.lower()
            or request.headers.get("accept", "").find("text/event-stream") >= 0
        )
        if is_stream:
            async def stream_generator():
                try:
                    async for chunk in response.aiter_bytes():
                        await _set_activity()
                        yield chunk
                finally:
                    await response.aclose()
                    release()

            return StreamingResponse(
                stream_generator(),
                status_code=response.status_code,
                headers=resp_headers,
                media_type="text/event-stream",
            )

        try:
            content = await response.aread()
        except httpx.RequestError as e:
            release()
            return Response(content=f"Proxy Error: {e}", status_code=502)
        finally:
            await response.aclose()
        release()
        return Response(content=content, status_code=response.status_code, headers=resp_headers)

    except Exception:
        # Last-resort guard: never leak an in-flight slot. Streaming
        # responses return above before this point, so they are not
        # double-released here.
        release()
        raise


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=31234)
