"""A threaded HTTP server with a real token-bucket rate limiter.

Shared by the transport, probe, and integration tests. Speaks HTTP/1.1 so that
keep-alive actually works, which is what makes connection-reuse assertions
meaningful.
"""
from __future__ import annotations

import contextlib
import http.server
import threading
import time


class TokenBucket:
    """Classic token bucket. rate=None means unlimited."""

    def __init__(self, rate: float | None, burst: float | None = None) -> None:
        self.rate = rate
        self.capacity = burst if burst is not None else max(1.0, rate or 1.0)
        self.tokens = self.capacity
        self.updated = time.monotonic()
        self.lock = threading.Lock()

    def take(self) -> tuple[bool, float]:
        """Return (allowed, seconds_until_next_token)."""
        if self.rate is None:
            return True, 0.0
        with self.lock:
            now = time.monotonic()
            self.tokens = min(self.capacity,
                              self.tokens + (now - self.updated) * self.rate)
            self.updated = now
            if self.tokens >= 1.0:
                self.tokens -= 1.0
                return True, 0.0
            return False, (1.0 - self.tokens) / self.rate


class ServerState:
    def __init__(self, mode: str, rate: float | None, burst: float | None,
                 retry_after: bool) -> None:
        self.mode = mode
        self.bucket = TokenBucket(rate, burst)
        self.send_retry_after = retry_after
        self.lock = threading.Lock()
        self.requests = 0
        self.throttled = 0
        self.connections = 0
        self.send_times: list[float] = []


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"  # required for keep-alive

    def log_message(self, *args):  # silence the test output
        pass

    def _reply(self, status: int, body: bytes, extra: dict[str, str] | None = None):
        self.send_response(status)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(body)))
        for key, value in (extra or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(body)

    def _handle(self):
        state = self.server.state
        length = int(self.headers.get("Content-Length") or 0)
        if length:
            self.rfile.read(length)

        with state.lock:
            state.requests += 1
            state.send_times.append(time.monotonic())

        if state.mode == "always_401":
            self._reply(401, b"unauthorized")
            return

        allowed, wait = state.bucket.take()
        if allowed:
            self._reply(200, b"ok")
            return

        with state.lock:
            state.throttled += 1
        extra = {}
        if state.send_retry_after:
            extra["Retry-After"] = str(max(1, int(round(wait))))
        self._reply(429, b"slow down", extra)

    do_GET = _handle
    do_POST = _handle
    do_PUT = _handle


class CountingServer(http.server.ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def process_request(self, request, client_address):
        with self.state.lock:
            self.state.connections += 1
        super().process_request(request, client_address)


@contextlib.contextmanager
def running_server(mode: str = "limit", rate: float | None = 40.0,
                   burst: float | None = None, retry_after: bool = True):
    """Run the fixture on an ephemeral port. Yields (base_url, state)."""
    if mode == "unlimited":
        rate = None
    server = CountingServer(("127.0.0.1", 0), Handler)
    server.state = ServerState(mode, rate, burst, retry_after)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    host, port = server.server_address[:2]
    try:
        yield f"http://{host}:{port}/probe", server.state
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
