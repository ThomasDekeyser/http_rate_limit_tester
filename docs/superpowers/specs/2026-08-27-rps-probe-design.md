# rps_probe — rate-limit discovery client

**Date:** 2026-08-27
**Status:** Approved for implementation

## Purpose

Find the maximum sustainable requests-per-second a single HTTP endpoint will
accept, by sending real requests to it and reacting to `429 Too Many Requests`
by reducing the send rate. The output is a number a caller can safely configure
in a production client, plus the observed ceiling it was derived from.

The tool is for endpoints the operator is authorized to test. This is stated in
the README and in the `--help` text.

## Success criteria

1. Pointed at a server with a known rate limit of R rps, the reported
   *observed ceiling* lands within 20% of R.
2. It never exceeds `--max-rate` (default 200 rps), regardless of server
   behaviour.
3. It honors `Retry-After` on `429`/`503` responses.
4. A misconfigured target (wrong URL, missing auth) is reported as a
   configuration error, not as a rate-limit finding.
5. Default run costs at most 500 requests and 120 seconds.

## Non-goals

- Multi-URL or multi-endpoint load profiles. One URL per run.
- Distributed load generation. Single process, single host.
- Throughput benchmarking or latency SLO validation. Latency is reported as
  context for the rate finding, not as a deliverable.
- HTTP/2. Standard library only means HTTP/1.1.

## Constraints

- Python 3.12, standard library only. No pip install, no venv. Single-file tool
  that can be copied to any host with Python 3.
- Concurrency via threads (`http.client` is blocking), because the stdlib
  ships no async HTTP client.

## Architecture

Seven units. Each has one purpose, a defined interface, and can be understood
without reading the others' internals.

| Unit | Purpose | Interface | Depends on |
| --- | --- | --- | --- |
| `Target` | Immutable request spec | `issue(conn) -> Outcome`, `connect() -> conn` | `http.client` |
| `Outcome` | Result of one request | dataclass, read-only | — |
| `Worker` | Thread owning one keep-alive connection | consumes work queue, produces `Outcome`s | `Target` |
| `RateController` | AIMD rate decisions. Pure logic, no I/O | `observe(IntervalStats) -> Decision` | — |
| `Scheduler` | Paces sends at the current rate | `run_interval(rate) -> IntervalStats` | monotonic clock, queues |
| `Probe` | Orchestration and stop conditions | `run() -> ProbeResult` | all of the above |
| `Report` | Rendering | `render(ProbeResult) -> str`, `write_csv(path)` | — |

### Connection handling

Each `Worker` holds one persistent HTTP/1.1 keep-alive connection for its
lifetime and reuses it for every request. Without this, TLS handshake cost
dominates and the tool measures the client host rather than the server's limit.
On a socket-level error a worker discards and rebuilds its connection; the
failed request is recorded as an error outcome, not retried.

### Concurrency model

A fixed pool of `--max-concurrency` worker threads (default 32). The
`Scheduler` enqueues one work item per scheduled send time; idle workers block
on the queue and cost nothing.

**Outcome attribution.** An outcome is attributed to the control interval in
which it *completed*, not the one in which it was sent, and the controller
evaluates each interval without waiting for in-flight requests to drain. This
keeps the loop non-blocking at the cost of a throttle signal occasionally
landing one interval late, which AIMD tolerates. At end of run the scheduler
stops enqueuing and drains outstanding requests before the final tally.

Sustaining rate R against latency L requires roughly `R x L` concurrent
requests. If the pool is too small the work queue backs up. The `Scheduler`
detects backlog (queue depth greater than zero at interval end) and the report
warns that the run was **concurrency-limited**, meaning the reported ceiling is
a floor on the true limit, not the limit itself.

## The AIMD controller

State: `rate` (float rps), `phase` (`SLOW_START` or `AIMD`), `peaks` (list of
pre-throttle rates), `alpha`.

Per control interval (`--interval`, default 1.0s), given that interval's
outcomes:

1. **Throttle signal** — one or more `429` or `503`:
   - Record the current rate in `peaks`.
   - `rate = max(min_rate, rate * beta)` (`--beta`, default 0.5).
   - Leave `SLOW_START` for `AIMD`. On the first transition, set
     `alpha = max(1.0, 0.05 * throttle_rate)`.
   - If a `Retry-After` header was present, pause sending for that duration,
     capped at `--max-retry-after` (default 10s). A pause suspends scheduling
     entirely; the interval clock resumes when the pause ends, and the paused
     span is not evaluated as a control interval. Pause time counts toward
     `--max-seconds`.
2. **Error signal** — no throttle, but non-throttle errors (other 5xx, socket
   errors, timeouts) exceed `--error-threshold` (default 0.10) of the interval:
   treat as a throttle signal for rate purposes, but count and report it
   separately. An application bug must not be silently reported as a rate limit.
3. **Clean interval:**
   - `SLOW_START`: `rate = min(max_rate, rate * 2)`
   - `AIMD`: `rate = min(max_rate, rate + alpha)`

`rate` is clamped to `[--min-rate (default 1.0), --max-rate (default 200.0)]` at
all times.

### Convergence

Converged when `len(peaks) >= 3` and the last three peaks all lie within
`--tolerance` (default 0.10) of their mean.

- **Observed ceiling** = mean of the last three peaks, reported with their
  standard deviation.
- **Recommended sustained rate** = observed ceiling x `--safety-factor`
  (default 0.90).

If the run stops on a budget cap before converging, the report says so and
falls back to the mean of whatever peaks exist; with no peaks at all it reports
that no limit was found below `--max-rate`.

## Stop conditions

Evaluated at each interval boundary; first to fire wins, and the report names
which one did.

| Condition | Default |
| --- | --- |
| Converged | 3 peaks within 10% |
| Total requests sent | `--max-requests` 500 |
| Elapsed wall clock | `--max-seconds` 120 |
| Fatal configuration error | first 10 requests all `401`/`403`/`404`/connect-failure |

The fatal-config check exists so a wrong URL or a missing token produces a
diagnosis instead of consuming the whole request budget.

## Safety

- `--max-rate` defaults to 200 rps. The tool never schedules above it. Going
  higher is an explicit act by the operator.
- A banner prints method, URL, rate cap and request budget before the first
  request is sent.
- `--header` values are redacted in the banner and CSV output.

## CLI

```
rps_probe.py URL [options]

  --method METHOD          default GET
  --header 'K: V'          repeatable
  --data BODY              request body; sets method to POST if unset
  --timeout SECONDS        per-request, default 10.0

  --start-rate RPS         default 5.0
  --min-rate RPS           default 1.0
  --max-rate RPS           default 200.0
  --beta FACTOR            multiplicative decrease, default 0.5
  --interval SECONDS       control interval, default 1.0
  --max-concurrency N      worker threads, default 32

  --max-requests N         default 500
  --max-seconds SECONDS    default 120
  --tolerance FRACTION     convergence, default 0.10
  --safety-factor FACTOR   default 0.90
  --error-threshold FRAC   default 0.10
  --max-retry-after SEC    default 10.0

  --csv PATH               per-interval log
  --quiet                  verdict only
```

Exit codes: `0` converged, `1` stopped on a budget cap without converging,
`2` invalid arguments (argparse's own convention, so it cannot be reassigned),
`3` fatal configuration error against the target.

## Output

```
rps_probe -> GET https://api.example.com/v1/thing
            cap 200.0 rps, budget 500 requests / 120s, 32 workers

  interval  target  sent  2xx  429  err  p50ms  p95ms  action
         1     5.0     5    5    0    0     84     91  slow-start x2
         2    10.0    10   10    0    0     86     94  slow-start x2
         ...
         7    56.0    56   49    7    0    142    310  429 -> x0.5

Verdict
  Converged after 3 throttle cycles       (stop reason: converged)
  Observed ceiling      52.4 rps  (mean pre-throttle peak, sd 3.1)
  Recommended sustained 47.2 rps  (ceiling x 0.90)
  First 429 at          56.0 rps
  Retry-After honored   3x (max 2.0s)
  Requests              384  (2xx 351, 429 27, 5xx 0, transport err 6)
```

## Testing

Test-driven, `unittest`, no test dependencies.

**`tests/test_rate_controller.py`** — the controller is pure, so these are
plain assertions over `observe()`:

- slow start doubles on a clean interval
- `429` records a peak, halves the rate, and switches phase to AIMD
- `503` is treated identically to `429`
- post-throttle clean intervals add `alpha`, not double
- rate clamps at `--min-rate` under sustained throttling
- rate clamps at `--max-rate` and stays there
- non-throttle errors below `--error-threshold` do not cut the rate
- non-throttle errors above `--error-threshold` do cut the rate, and are
  reported as errors rather than throttles
- convergence fires on three peaks within tolerance, and does not fire on three
  peaks outside it
- `Retry-After` produces a pause capped at `--max-retry-after`

**`tests/test_probe_integration.py`** — a local `http.server` fixture
implementing a real token-bucket limiter at a known rate, returning `429` with
`Retry-After` when the bucket is empty:

- against a 40 rps limiter, the observed ceiling is within 20% of 40
- against a limiter with no limit, the run stops at `--max-rate` and reports
  that no limit was found
- against a server returning `401` for everything, the run exits `3` with a
  configuration diagnosis and fewer than 20 requests sent (10 is the trigger
  threshold; the slack covers requests already in flight)
- `Retry-After` pauses are actually observed (no requests sent during the pause
  window)
- keep-alive is verified: the fixture counts accepted connections and asserts it
  is on the order of the worker count, not the request count

## Files

```
rps_probe.py
tests/test_rate_controller.py
tests/test_probe_integration.py
README.md
```
