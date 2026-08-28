#!/usr/bin/env python3
"""Find the maximum sustainable requests/second of one HTTP endpoint.

Ramps real traffic at an increasing rate and backs off when the server answers
429 (or 503), converging on the rate the server will actually sustain.

Only point this at endpoints you are authorized to load-test.
"""
from __future__ import annotations

import argparse
import csv
import dataclasses
import datetime
import email.utils
import enum
import http.client
import math
import queue
import re
import statistics
import sys
import threading
import time
import urllib.parse

EXIT_CONVERGED = 0
EXIT_NO_CONVERGENCE = 1
EXIT_BAD_ARGS = 2
EXIT_FATAL_CONFIG = 3


@dataclasses.dataclass(frozen=True)
class ProbeConfig:
    """Everything the probe needs to run. Immutable once built."""

    url: str = ""
    method: str = "GET"
    headers: tuple[tuple[str, str], ...] = ()
    body: bytes | None = None
    timeout: float = 10.0

    start_rate: float = 5.0
    min_rate: float = 1.0
    max_rate: float = 200.0
    beta: float = 0.5
    alpha_fraction: float = 0.05
    interval: float = 1.0
    max_concurrency: int = 32

    max_requests: int = 500
    max_seconds: float = 120.0
    tolerance: float = 0.10
    safety_factor: float = 0.90
    error_threshold: float = 0.10
    max_retry_after: float = 10.0
    convergence_peaks: int = 3

    csv_path: str | None = None
    quiet: bool = False


# CR, LF and NUL cannot appear in an HTTP header. Rejecting them early matters
# for more than protocol correctness: http.client's own error message embeds the
# offending value, and that string would otherwise travel into a transport-error
# Outcome, then into the fatal-config diagnosis, then to stdout.
_ILLEGAL_HEADER_CHARS = re.compile(r"[\r\n\x00]")


def parse_header(raw: str) -> tuple[str, str]:
    """Parse a 'Name: value' header argument.

    No error raised here echoes the offending text: these messages reach stderr
    via parser.error, and the text may be a credential.
    """
    name, sep, value = raw.partition(":")
    if not sep:
        raise ValueError(
            "header must be in 'Name: value' form, but no colon was found "
            "(the argument is not echoed here in case it is a credential)")
    name = name.strip()
    if not name:
        raise ValueError("header name must not be empty")
    if _ILLEGAL_HEADER_CHARS.search(name):
        raise ValueError(
            "a header name contains a carriage return, newline or NUL and "
            "cannot be sent (the text is not echoed here in case it is a "
            "credential)")
    value = value.strip()
    if _ILLEGAL_HEADER_CHARS.search(value):
        raise ValueError(
            f"the value for header {name!r} contains a carriage return, "
            "newline or NUL and cannot be sent (the value is not echoed here "
            "because it may be a credential)")
    return name, value


def validate_config(cfg: ProbeConfig) -> None:
    """Raise ValueError with a human-readable message for any bad setting."""
    if cfg.url:
        scheme = urllib.parse.urlsplit(cfg.url).scheme
        if scheme not in ("http", "https"):
            raise ValueError(f"url scheme must be http or https, got {scheme!r}")
        if not urllib.parse.urlsplit(cfg.url).hostname:
            raise ValueError("url must include a hostname")
    if cfg.timeout <= 0:
        raise ValueError("--timeout must be greater than 0")
    for name, value in cfg.headers:
        if _ILLEGAL_HEADER_CHARS.search(name):
            raise ValueError(
                "a header name contains a carriage return, newline or NUL and "
                "cannot be sent (the text is not echoed here in case it is a "
                "credential)")
        if _ILLEGAL_HEADER_CHARS.search(value):
            raise ValueError(
                f"the value for header {name!r} contains a carriage return, "
                "newline or NUL and cannot be sent (the value is not echoed "
                "here because it may be a credential)")
    if not 0.0 < cfg.beta < 1.0:
        raise ValueError("--beta must be between 0 and 1 exclusive")
    if cfg.min_rate <= 0:
        raise ValueError("--min-rate must be greater than 0")
    if cfg.max_rate < cfg.min_rate:
        raise ValueError("--max-rate must be at least --min-rate")
    if not cfg.min_rate <= cfg.start_rate <= cfg.max_rate:
        raise ValueError("--start-rate must be between --min-rate and --max-rate")
    if cfg.interval <= 0:
        raise ValueError("--interval must be greater than 0")
    if cfg.max_concurrency < 1:
        raise ValueError("--max-concurrency must be at least 1")
    if cfg.max_requests < 1:
        raise ValueError("--max-requests must be at least 1")
    if cfg.max_seconds <= 0:
        raise ValueError("--max-seconds must be greater than 0")
    if not 0.0 < cfg.tolerance < 1.0:
        raise ValueError("--tolerance must be between 0 and 1 exclusive")
    if not 0.0 < cfg.safety_factor <= 1.0:
        raise ValueError("--safety-factor must be greater than 0 and at most 1")
    if not 0.0 <= cfg.error_threshold <= 1.0:
        raise ValueError("--error-threshold must be between 0 and 1")
    if cfg.max_retry_after < 0:
        raise ValueError("--max-retry-after must not be negative")
    if cfg.alpha_fraction <= 0:
        raise ValueError("--alpha-fraction must be greater than 0")
    if cfg.convergence_peaks < 2:
        raise ValueError("--convergence-peaks must be at least 2")


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="rps_probe.py",
        description="Find the max sustainable requests/second for one URL. "
                    "Only use against endpoints you are authorized to test.",
    )
    p.add_argument("url", help="target URL")
    p.add_argument("--method", default=None, help="HTTP method (default GET)")
    p.add_argument("--header", action="append", default=[], metavar="'K: V'",
                   help="request header, repeatable")
    p.add_argument("--data", default=None, help="request body; implies POST")
    p.add_argument("--timeout", type=float, default=10.0, metavar="SECONDS")

    p.add_argument("--start-rate", type=float, default=5.0, metavar="RPS")
    p.add_argument("--min-rate", type=float, default=1.0, metavar="RPS")
    p.add_argument("--max-rate", type=float, default=200.0, metavar="RPS",
                   help="hard ceiling; the probe never schedules above this")
    p.add_argument("--beta", type=float, default=0.5, metavar="FACTOR",
                   help="multiplicative decrease on throttle")
    p.add_argument("--alpha-fraction", type=float, default=0.05, metavar="FRAC",
                   help="additive increase, as a fraction of the first throttle rate")
    p.add_argument("--interval", type=float, default=1.0, metavar="SECONDS",
                   help="control interval")
    p.add_argument("--max-concurrency", type=int, default=32, metavar="N",
                   help="worker threads")

    p.add_argument("--max-requests", type=int, default=500, metavar="N")
    p.add_argument("--max-seconds", type=float, default=120.0, metavar="SECONDS")
    p.add_argument("--tolerance", type=float, default=0.10, metavar="FRACTION")
    p.add_argument("--safety-factor", type=float, default=0.90, metavar="FACTOR")
    p.add_argument("--error-threshold", type=float, default=0.10, metavar="FRACTION")
    p.add_argument("--max-retry-after", type=float, default=10.0, metavar="SECONDS")
    p.add_argument("--convergence-peaks", type=int, default=3, metavar="N")

    p.add_argument("--csv", dest="csv_path", default=None, metavar="PATH",
                   help="write a per-interval log")
    p.add_argument("--quiet", action="store_true", help="print the verdict only")
    return p


def config_from_args(args: argparse.Namespace) -> ProbeConfig:
    """Turn parsed arguments into a validated-shape ProbeConfig.

    Raises ValueError on a malformed --header. Range checks live in
    validate_config so they can be exercised without argparse.
    """
    body = args.data.encode() if args.data is not None else None
    if args.method is not None:
        method = args.method.upper()
    else:
        method = "POST" if body is not None else "GET"
    return ProbeConfig(
        url=args.url,
        method=method,
        headers=tuple(parse_header(h) for h in args.header),
        body=body,
        timeout=args.timeout,
        start_rate=args.start_rate,
        min_rate=args.min_rate,
        max_rate=args.max_rate,
        beta=args.beta,
        alpha_fraction=args.alpha_fraction,
        interval=args.interval,
        max_concurrency=args.max_concurrency,
        max_requests=args.max_requests,
        max_seconds=args.max_seconds,
        tolerance=args.tolerance,
        safety_factor=args.safety_factor,
        error_threshold=args.error_threshold,
        max_retry_after=args.max_retry_after,
        convergence_peaks=args.convergence_peaks,
        csv_path=args.csv_path,
        quiet=args.quiet,
    )


THROTTLE_STATUSES = frozenset({429, 503})
FATAL_STATUSES = frozenset({401, 403, 404})


def percentile(values: list[float], p: float) -> float:
    """Linear-interpolated percentile. p is a fraction in [0, 1]."""
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    k = (len(ordered) - 1) * p
    low = math.floor(k)
    high = math.ceil(k)
    if low == high:
        return ordered[int(k)]
    return ordered[low] * (high - k) + ordered[high] * (k - low)


def parse_retry_after(value: str | None) -> float | None:
    """Parse a Retry-After header into seconds from now.

    Accepts both the delta-seconds and HTTP-date forms. Returns None if the
    header is absent or unparseable, and never returns a negative delay.
    """
    if value is None:
        return None
    value = value.strip()
    if not value:
        return None
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    try:
        when = email.utils.parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if when is None:
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=datetime.timezone.utc)
    now = datetime.datetime.now(datetime.timezone.utc)
    return max(0.0, (when - now).total_seconds())


@dataclasses.dataclass(frozen=True)
class Outcome:
    """The result of exactly one request. status is None for transport errors."""

    status: int | None
    latency: float
    retry_after: float | None = None
    error: str | None = None

    @property
    def is_success(self) -> bool:
        return self.status is not None and 200 <= self.status < 300

    @property
    def is_throttle(self) -> bool:
        return self.status in THROTTLE_STATUSES

    @property
    def is_server_error(self) -> bool:
        return (self.status is not None
                and self.status >= 500
                and self.status not in THROTTLE_STATUSES)

    @property
    def is_transport_error(self) -> bool:
        return self.status is None

    @property
    def is_fatal_config(self) -> bool:
        return self.status in FATAL_STATUSES


@dataclasses.dataclass(frozen=True)
class IntervalStats:
    """What happened during one control interval.

    Outcomes are attributed to the interval in which they *completed*, per the
    spec, so `completed` need not equal `sent`.
    """

    index: int
    target_rate: float
    sent: int
    outcomes: tuple[Outcome, ...]
    backlog: int

    @property
    def completed(self) -> int:
        return len(self.outcomes)

    @property
    def successes(self) -> int:
        return sum(1 for o in self.outcomes if o.is_success)

    @property
    def throttles(self) -> list[Outcome]:
        return [o for o in self.outcomes if o.is_throttle]

    @property
    def server_errors(self) -> int:
        return sum(1 for o in self.outcomes if o.is_server_error)

    @property
    def transport_errors(self) -> int:
        return sum(1 for o in self.outcomes if o.is_transport_error)

    @property
    def error_fraction(self) -> float:
        """Share of the interval that failed for reasons other than throttling."""
        if not self.outcomes:
            return 0.0
        return (self.server_errors + self.transport_errors) / len(self.outcomes)

    @property
    def max_retry_after(self) -> float | None:
        waits = [o.retry_after for o in self.throttles if o.retry_after is not None]
        return max(waits) if waits else None

    def latency_ms(self, p: float) -> float:
        latencies = [o.latency for o in self.outcomes if not o.is_transport_error]
        return percentile(latencies, p) * 1000.0


class Action(enum.Enum):
    """What the controller did at an interval boundary."""

    SLOW_START = "slow-start x1.5"
    INCREASE = "increase +alpha"
    THROTTLE_CUT = "throttle -> cut"
    ERROR_CUT = "errors -> cut"
    HOLD = "hold (no completions)"


@dataclasses.dataclass(frozen=True)
class Decision:
    """The controller's output for one interval."""

    rate: float
    action: Action
    pause: float = 0.0
    converged: bool = False


class Phase(enum.Enum):
    SLOW_START = "slow_start"
    AIMD = "aimd"


class RateController:
    """Pure AIMD rate logic. No I/O, no clock — fully deterministic.

    Slow start doubles the rate every clean interval so a high limit is found
    quickly. The first pushback switches to additive-increase /
    multiplicative-decrease, which is what actually converges.

    A peak is the target rate in effect when the server threw pushback, and the
    reported ceiling is the mean of the most recent `convergence_peaks` of them.
    Only genuine throttles (429/503) contribute a peak: an error-driven cut
    lowers the rate but must not be reported as a discovered rate limit.
    """

    def __init__(self, config: ProbeConfig) -> None:
        self.config = config
        self.rate = self._clamp(config.start_rate)
        self.phase = Phase.SLOW_START
        self.peaks: list[float] = []
        self.alpha: float | None = None
        self.first_throttle_rate: float | None = None
        self.pauses: list[float] = []
        self.error_cuts = 0

    def observe(self, stats: IntervalStats) -> Decision:
        if stats.completed == 0:
            # Everything is still in flight; increasing now would be blind.
            return Decision(self.rate, Action.HOLD, 0.0, self._converged())

        throttled = bool(stats.throttles)
        errored = stats.error_fraction > self.config.error_threshold

        if throttled or errored:
            if throttled:
                self.peaks.append(stats.target_rate)
            else:
                self.error_cuts += 1
            self._enter_aimd(stats.target_rate, throttled)
            self.rate = self._clamp(self.rate * self.config.beta)
            pause = 0.0
            if throttled and stats.max_retry_after is not None:
                pause = min(stats.max_retry_after, self.config.max_retry_after)
                if pause > 0:
                    self.pauses.append(pause)
            action = Action.THROTTLE_CUT if throttled else Action.ERROR_CUT
            return Decision(self.rate, action, pause, self._converged())

        if self.phase is Phase.SLOW_START:
            self.rate = self._clamp(self.rate * 1.5)
            return Decision(self.rate, Action.SLOW_START, 0.0, self._converged())

        self.rate = self._clamp(self.rate + (self.alpha or 1.0))
        return Decision(self.rate, Action.INCREASE, 0.0, self._converged())

    def ceiling(self) -> float | None:
        """Mean of the most recent peaks — the observed rate limit."""
        window = self._window()
        if not window:
            return None
        return sum(window) / len(window)

    def ceiling_sd(self) -> float:
        window = self._window()
        if len(window) < 2:
            return 0.0
        return statistics.pstdev(window)

    def recommended(self) -> float | None:
        """The ceiling discounted by the safety factor — the number to configure."""
        observed = self.ceiling()
        if observed is None:
            return None
        return observed * self.config.safety_factor

    def _enter_aimd(self, throttle_rate: float, throttled: bool) -> None:
        if self.phase is Phase.AIMD:
            return
        self.phase = Phase.AIMD
        self.alpha = max(1.0, self.config.alpha_fraction * throttle_rate)
        if throttled:
            self.first_throttle_rate = throttle_rate

    def _window(self) -> list[float]:
        return self.peaks[-self.config.convergence_peaks:]

    def _converged(self) -> bool:
        window = self._window()
        if len(window) < self.config.convergence_peaks:
            return False
        mean = sum(window) / len(window)
        if mean <= 0:
            return False
        return all(abs(peak - mean) <= self.config.tolerance * mean
                   for peak in window)

    def _clamp(self, rate: float) -> float:
        return max(self.config.min_rate, min(self.config.max_rate, rate))


_STOP = object()  # sentinel that tells a worker to exit


@dataclasses.dataclass(frozen=True)
class Target:
    """An immutable request spec plus the two operations to perform it."""

    url: str
    method: str
    headers: tuple[tuple[str, str], ...]
    body: bytes | None
    timeout: float

    @classmethod
    def from_config(cls, config: ProbeConfig) -> Target:
        return cls(url=config.url, method=config.method, headers=config.headers,
                   body=config.body, timeout=config.timeout)

    @property
    def request_path(self) -> str:
        parts = urllib.parse.urlsplit(self.url)
        return urllib.parse.urlunsplit(("", "", parts.path or "/", parts.query, ""))

    def connect(self) -> http.client.HTTPConnection:
        parts = urllib.parse.urlsplit(self.url)
        if parts.scheme == "https":
            return http.client.HTTPSConnection(
                parts.hostname, parts.port or 443, timeout=self.timeout)
        return http.client.HTTPConnection(
            parts.hostname, parts.port or 80, timeout=self.timeout)

    def issue(self, conn: http.client.HTTPConnection) -> Outcome:
        """Perform one request on an existing connection.

        Never raises: any failure becomes a transport-error Outcome, because the
        caller needs a measurement for every attempt.
        """
        started = time.monotonic()
        try:
            conn.request(self.method, self.request_path, body=self.body,
                         headers=dict(self.headers))
            response = conn.getresponse()
            response.read()  # must drain the body or keep-alive breaks
            return Outcome(
                status=response.status,
                latency=time.monotonic() - started,
                retry_after=parse_retry_after(response.getheader("Retry-After")),
            )
        except Exception as exc:  # socket, timeout, protocol — all the same to us
            return Outcome(status=None, latency=time.monotonic() - started,
                           error=f"{type(exc).__name__}: {exc}")


class Worker(threading.Thread):
    """One thread, one keep-alive connection, reused for every request."""

    def __init__(self, target: Target, work_q: queue.Queue,
                 result_q: queue.Queue) -> None:
        super().__init__(daemon=True)
        self.target = target
        self.work_q = work_q
        self.result_q = result_q
        self.conn: http.client.HTTPConnection | None = None
        self.connections_opened = 0
        self._conn_unused = False

    def run(self) -> None:
        while True:
            item = self.work_q.get()
            if item is _STOP:
                self._reset()
                return
            self.result_q.put(self._perform())

    def _perform(self) -> Outcome:
        if self.conn is None:
            try:
                self.conn = self.target.connect()
            except Exception as exc:
                self.conn = None
                return Outcome(status=None, latency=0.0,
                               error=f"{type(exc).__name__}: {exc}")
            self._conn_unused = True
        outcome = self.target.issue(self.conn)
        if outcome.is_transport_error:
            self._reset()  # a broken connection cannot be reused
        elif self._conn_unused:
            # The response proves the server actually accepted this connection.
            self.connections_opened += 1
            self._conn_unused = False
        return outcome

    def _reset(self) -> None:
        if self.conn is not None:
            try:
                self.conn.close()
            except Exception:
                pass
        self.conn = None
        self._conn_unused = False


class ThreadedTransport:
    """A fixed pool of keep-alive workers behind a submit/poll interface.

    The pool size is a hard concurrency cap. When the offered rate exceeds what
    the pool can carry, work backs up in the queue and `backlog()` reports it —
    which is how the probe knows its answer is a floor rather than a limit.
    """

    def __init__(self, target: Target, size: int) -> None:
        self.target = target
        self.size = size
        self.work_q: queue.Queue = queue.Queue()
        self.result_q: queue.Queue = queue.Queue()
        self.workers: list[Worker] = []
        self._submitted = 0
        self._received = 0

    def start(self) -> None:
        self.workers = [Worker(self.target, self.work_q, self.result_q)
                        for _ in range(self.size)]
        for worker in self.workers:
            worker.start()

    def submit(self) -> None:
        self._submitted += 1
        self.work_q.put(None)

    def poll(self) -> list[Outcome]:
        """Non-blocking drain of everything that has completed so far."""
        collected = []
        while True:
            try:
                collected.append(self.result_q.get_nowait())
            except queue.Empty:
                break
        self._received += len(collected)
        return collected

    def outstanding(self) -> int:
        return self._submitted - self._received

    def backlog(self) -> int:
        return self.work_q.qsize()

    @property
    def connections_opened(self) -> int:
        return sum(w.connections_opened for w in self.workers)

    def stop(self) -> None:
        """Abandon un-started work, then shut every worker down.

        Purging first is what bounds shutdown: _STOP is FIFO-queued behind
        pending items, so without this a backlogged worker would have to drain
        its whole queue before seeing the sentinel — and it would keep sending
        requests after the run had already ended.
        """
        while True:
            try:
                self.work_q.get_nowait()
            except queue.Empty:
                break
        for _ in self.workers:
            self.work_q.put(_STOP)
        for worker in self.workers:
            worker.join(timeout=self.target.timeout + 2.0)


class SimulatedTransport:
    """In-process transport backed by a token bucket on an injected clock.

    Exists so the control loop's accuracy can be tested deterministically,
    with no sockets and no real time. Not used by the CLI.
    """

    def __init__(self, rate_limit: float | None, burst: float | None = None,
                 latency: float = 0.02, clock=time.monotonic) -> None:
        self.rate_limit = rate_limit
        self.capacity = burst if burst is not None else max(1.0, rate_limit or 1.0)
        self.tokens = self.capacity
        self.latency = latency
        self.clock = clock
        self.updated = clock()
        self.pending: list[Outcome] = []
        self.submitted = 0
        self._received = 0
        self.connections_opened = 0

    def start(self) -> None:
        self.updated = self.clock()

    def submit(self) -> None:
        self.submitted += 1
        self.pending.append(self._respond())

    def poll(self) -> list[Outcome]:
        ready, self.pending = self.pending, []
        self._received += len(ready)
        return ready

    def outstanding(self) -> int:
        return self.submitted - self._received - len(self.pending)

    def backlog(self) -> int:
        return 0

    def stop(self) -> None:
        pass

    def _respond(self) -> Outcome:
        if self.rate_limit is None:
            return Outcome(status=200, latency=self.latency)
        now = self.clock()
        self.tokens = min(self.capacity,
                          self.tokens + (now - self.updated) * self.rate_limit)
        self.updated = now
        if self.tokens >= 1.0:
            self.tokens -= 1.0
            return Outcome(status=200, latency=self.latency)
        wait = (1.0 - self.tokens) / self.rate_limit
        return Outcome(status=429, latency=self.latency,
                       retry_after=max(1.0, round(wait)))


class Scheduler:
    """Paces sends at a target rate and reports what completed in the window.

    Clock and sleep are injected so the pacing logic can be tested on virtual
    time instead of real seconds.
    """

    def __init__(self, transport, clock=time.monotonic, sleep=time.sleep) -> None:
        self.transport = transport
        self.clock = clock
        self.sleep = sleep

    def run_interval(self, index: int, rate: float, duration: float) -> IntervalStats:
        count = max(1, int(round(rate * duration)))
        gap = duration / count
        started = self.clock()
        for slot in range(count):
            due = started + slot * gap
            delay = due - self.clock()
            if delay > 0:
                self.sleep(delay)
            self.transport.submit()
        remaining = (started + duration) - self.clock()
        if remaining > 0:
            self.sleep(remaining)
        return IntervalStats(
            index=index,
            target_rate=rate,
            sent=count,
            outcomes=tuple(self.transport.poll()),
            backlog=self.transport.backlog(),
        )

    def drain(self, timeout: float) -> list[Outcome]:
        """Wait out in-flight requests at end of run, up to `timeout`."""
        collected: list[Outcome] = []
        deadline = self.clock() + timeout
        while self.transport.outstanding() > 0:
            collected.extend(self.transport.poll())
            if self.transport.outstanding() <= 0:
                break
            remaining = deadline - self.clock()
            # Explicit epsilon break: comparing clock() < deadline instead lets
            # float accumulation of the 0.05 sleeps leave a ~1e-13 residue, and
            # the loop then advances the clock 1e-13 at a time — effectively
            # forever under a virtual clock.
            if remaining <= 1e-9:
                break
            self.sleep(min(0.05, remaining))
        collected.extend(self.transport.poll())
        return collected


FATAL_PROBE_MIN = 10  # completions to see before declaring a broken target


class StopReason(enum.Enum):
    CONVERGED = "converged"
    MAX_REQUESTS = "max-requests budget reached"
    MAX_SECONDS = "max-seconds budget reached"
    FATAL_CONFIG = "fatal configuration error"


@dataclasses.dataclass
class ProbeResult:
    config: ProbeConfig
    intervals: list[tuple[IntervalStats, Decision]]
    stop_reason: StopReason
    elapsed: float
    total_sent: int
    total_completed: int
    total_success: int
    total_throttle: int
    total_server_error: int
    total_transport_error: int
    total_other: int
    peaks: list[float]
    pauses: list[float]
    error_cuts: int
    ceiling: float | None
    ceiling_sd: float
    recommended: float | None
    first_throttle_rate: float | None
    connections_opened: int
    concurrency_limited: bool
    fatal_message: str | None

    @property
    def exit_code(self) -> int:
        if self.stop_reason is StopReason.FATAL_CONFIG:
            return EXIT_FATAL_CONFIG
        if self.stop_reason is StopReason.CONVERGED:
            return EXIT_CONVERGED
        return EXIT_NO_CONVERGENCE


class Probe:
    """Runs the control loop: interval, decide, check stop conditions, repeat."""

    def __init__(self, config: ProbeConfig, transport=None,
                 clock=time.monotonic, sleep=time.sleep) -> None:
        self.config = config
        self.clock = clock
        self.sleep = sleep
        self.target = Target.from_config(config)
        self.transport = transport or ThreadedTransport(
            self.target, size=config.max_concurrency)
        self.scheduler = Scheduler(self.transport, clock=clock, sleep=sleep)
        self.controller = RateController(config)

    def run(self) -> ProbeResult:
        cfg = self.config
        records: list[tuple[IntervalStats, Decision]] = []
        totals = {"sent": 0, "completed": 0, "success": 0, "throttle": 0,
                  "server_error": 0, "transport_error": 0, "other": 0}
        fatal_like = 0
        fatal_message: str | None = None
        stop_reason = StopReason.MAX_SECONDS
        concurrency_limited = False
        index = 0

        self.transport.start()
        started = self.clock()
        try:
            while True:
                if self.clock() - started >= cfg.max_seconds:
                    stop_reason = StopReason.MAX_SECONDS
                    break
                if totals["sent"] >= cfg.max_requests:
                    stop_reason = StopReason.MAX_REQUESTS
                    break

                index += 1
                stats = self.scheduler.run_interval(
                    index, self.controller.rate, cfg.interval)
                totals["sent"] += stats.sent
                self._tally(totals, stats.outcomes)
                fatal_like += sum(1 for o in stats.outcomes
                                  if o.is_fatal_config or o.is_transport_error)
                if stats.backlog > 0:
                    concurrency_limited = True

                decision = self.controller.observe(stats)
                records.append((stats, decision))

                if (totals["completed"] >= FATAL_PROBE_MIN
                        and fatal_like == totals["completed"]):
                    stop_reason = StopReason.FATAL_CONFIG
                    fatal_message = self._diagnose(records)
                    break
                if decision.converged:
                    stop_reason = StopReason.CONVERGED
                    break
                if decision.pause > 0:
                    self.sleep(decision.pause)
        finally:
            late = self.scheduler.drain(cfg.timeout + 1.0)
            self._tally(totals, late)
            self.transport.stop()

        return ProbeResult(
            config=cfg,
            intervals=records,
            stop_reason=stop_reason,
            elapsed=self.clock() - started,
            total_sent=totals["sent"],
            total_completed=totals["completed"],
            total_success=totals["success"],
            total_throttle=totals["throttle"],
            total_server_error=totals["server_error"],
            total_transport_error=totals["transport_error"],
            total_other=totals["other"],
            peaks=list(self.controller.peaks),
            pauses=list(self.controller.pauses),
            error_cuts=self.controller.error_cuts,
            ceiling=self.controller.ceiling(),
            ceiling_sd=self.controller.ceiling_sd(),
            recommended=self.controller.recommended(),
            first_throttle_rate=self.controller.first_throttle_rate,
            connections_opened=getattr(self.transport, "connections_opened", 0),
            concurrency_limited=concurrency_limited,
            fatal_message=fatal_message,
        )

    @staticmethod
    def _tally(totals: dict[str, int], outcomes) -> None:
        for outcome in outcomes:
            totals["completed"] += 1
            if outcome.is_success:
                totals["success"] += 1
            elif outcome.is_throttle:
                totals["throttle"] += 1
            elif outcome.is_server_error:
                totals["server_error"] += 1
            elif outcome.is_transport_error:
                totals["transport_error"] += 1
            else:
                # Everything else: non-throttle 4xx (401/403/404 and friends),
                # 3xx, anything unexpected. This branch exists so the four
                # named buckets plus `other` always reconcile against
                # `completed` — without it a 401 storm would increment only
                # `completed` and the report would silently lose those
                # responses.
                totals["other"] += 1

    @staticmethod
    def _diagnose(records: list[tuple[IntervalStats, Decision]]) -> str:
        statuses: dict[str, int] = {}
        for stats, _ in records:
            for outcome in stats.outcomes:
                key = str(outcome.status) if outcome.status else (
                    outcome.error or "transport error")
                statuses[key] = statuses.get(key, 0) + 1
        summary = ", ".join(f"{key} x{count}" for key, count in
                            sorted(statuses.items(), key=lambda kv: -kv[1]))
        return ("every request failed before any rate limit was observed "
                f"({summary}) — check the URL, method, and auth headers")


def redact_headers(headers: tuple[tuple[str, str], ...]) -> str:
    if not headers:
        return "none"
    return ", ".join(f"{name}: <redacted>" for name, _ in headers)


def render_banner(config: ProbeConfig) -> str:
    return (
        f"rps_probe -> {config.method} {config.url}\n"
        f"            cap {config.max_rate:.1f} rps, budget "
        f"{config.max_requests} requests / {config.max_seconds:.0f}s, "
        f"{config.max_concurrency} workers\n"
        f"            headers: {redact_headers(config.headers)}\n"
    )


_TABLE_HEADER = ("interval  target  sent  done   2xx  429  err  "
                 "p50ms  p95ms  action")


def scrub_header_values(text: str, headers: tuple[tuple[str, str], ...]) -> str:
    """Replace any configured header value appearing verbatim in `text`.

    A last-ditch guard for the display layer, not a complete one: it matches
    only unescaped, byte-for-byte occurrences. An exception that renders a
    value through repr() escapes control characters (a CR becomes the two
    characters '\\' and 'r'), and this function will not match that form.

    The real protection is upstream — parse_header and validate_config reject
    control characters, so no such value reaches http.client in the first
    place. This exists to catch a valid-but-secret value that some other
    exception embeds verbatim.
    """
    for _, value in headers:
        if value:
            text = text.replace(value, "<redacted>")
    return text


def render_table(result: ProbeResult) -> str:
    lines = [_TABLE_HEADER]
    for stats, decision in result.intervals:
        errors = stats.server_errors + stats.transport_errors
        lines.append(
            f"{stats.index:>8}  {stats.target_rate:>6.1f}  {stats.sent:>4}  "
            f"{stats.completed:>4}  {stats.successes:>4}  "
            f"{len(stats.throttles):>3}  {errors:>3}  "
            f"{stats.latency_ms(0.50):>5.0f}  {stats.latency_ms(0.95):>5.0f}  "
            f"{decision.action.value}"
        )
    return "\n".join(lines)


def render_verdict(result: ProbeResult) -> str:
    lines = ["Verdict"]
    lines.append(f"  Stop reason           {result.stop_reason.value}")

    if result.stop_reason is StopReason.FATAL_CONFIG:
        lines.append("  Diagnosis             " + scrub_header_values(
            result.fatal_message or "", result.config.headers))
    elif result.ceiling is None:
        lines.append(f"  No rate limit found below {result.config.max_rate:.1f} rps "
                     "— raise --max-rate to keep looking")
    else:
        label = ("Converged" if result.stop_reason is StopReason.CONVERGED
                 else "PROVISIONAL (did not converge)")
        lines.append(f"  Result                {label}")
        lines.append(f"  Observed ceiling      {result.ceiling:.1f} rps  "
                     f"(mean pre-throttle peak, sd {result.ceiling_sd:.1f}, "
                     f"{len(result.peaks)} peaks)")
        if result.recommended is not None:
            lines.append(
                f"  Recommended sustained {result.recommended:.1f} rps  "
                f"(ceiling x {result.config.safety_factor:.2f})")
        if result.first_throttle_rate is not None:
            lines.append(f"  First throttle at     "
                         f"{result.first_throttle_rate:.1f} rps")

    if result.pauses:
        lines.append(f"  Retry-After honored   {len(result.pauses)}x "
                     f"(max {max(result.pauses):.1f}s)")
    if result.error_cuts:
        lines.append(f"  Error-driven cuts     {result.error_cuts} "
                     "(non-throttle failures above --error-threshold; "
                     "these do not count toward the ceiling)")
    if result.concurrency_limited:
        lines.append("  WARNING               work queue backed up: the client was "
                     "concurrency-limited, so the ceiling above is a floor on the "
                     "true limit. Raise --max-concurrency and re-run.")

    # These five buckets are exhaustive and must reconcile against
    # total_completed — see Probe._tally's else branch.
    lines.append(
        f"  Requests              {result.total_sent} sent, "
        f"{result.total_completed} completed  "
        f"(2xx {result.total_success}, throttle {result.total_throttle}, "
        f"5xx {result.total_server_error}, "
        f"transport {result.total_transport_error}, "
        f"other {result.total_other})")
    lines.append(f"  Elapsed               {result.elapsed:.1f}s, "
                 f"{result.connections_opened} connections opened")
    return "\n".join(lines)


_CSV_COLUMNS = ["interval", "target_rate", "sent", "completed", "success",
                "throttle", "server_error", "transport_error", "p50_ms",
                "p95_ms", "action", "new_rate", "pause", "backlog"]


def write_csv(result: ProbeResult, path: str) -> None:
    """Per-interval log. Never contains header values."""
    with open(path, "w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(_CSV_COLUMNS)
        for stats, decision in result.intervals:
            writer.writerow([
                stats.index, f"{stats.target_rate:.3f}", stats.sent,
                stats.completed, stats.successes, len(stats.throttles),
                stats.server_errors, stats.transport_errors,
                f"{stats.latency_ms(0.50):.1f}", f"{stats.latency_ms(0.95):.1f}",
                decision.action.value, f"{decision.rate:.3f}",
                f"{decision.pause:.3f}", stats.backlog,
            ])


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        config = config_from_args(args)
        validate_config(config)
    except ValueError as exc:
        parser.error(str(exc))  # exits 2

    if not config.quiet:
        print(render_banner(config), file=sys.stderr)

    result = Probe(config).run()

    if not config.quiet:
        print(render_table(result))
        print()
    print(render_verdict(result))

    if config.csv_path:
        write_csv(result, config.csv_path)
        print(f"\nPer-interval log written to {config.csv_path}")
    return result.exit_code


if __name__ == "__main__":
    sys.exit(main())
