import dataclasses
import unittest

from rps_probe import Outcome, Probe, ProbeConfig, ProbeResult, StopReason

BASE = ProbeConfig(url="http://example.test/x", start_rate=4.0, min_rate=1.0,
                   max_rate=64.0, interval=1.0, max_concurrency=4,
                   max_requests=100, max_seconds=60.0, tolerance=0.10,
                   convergence_peaks=3, alpha_fraction=0.25)


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def time(self):
        return self.now

    def sleep(self, seconds):
        if seconds > 0:
            self.now += seconds


class ScriptedTransport:
    """Completes each submit instantly with a status chosen by a rule."""

    def __init__(self, rule):
        self.rule = rule
        self.submitted = 0
        self.pending = []
        self._received = 0
        self.started = False
        self.stopped = False
        self.connections_opened = 2

    def start(self):
        self.started = True

    def submit(self):
        self.submitted += 1
        self.pending.append(self.rule(self.submitted))

    def poll(self):
        out, self.pending = self.pending, []
        self._received += len(out)
        return out

    def outstanding(self):
        return self.submitted - self._received - len(self.pending)

    def backlog(self):
        return 0

    def stop(self):
        self.stopped = True


def always(status):
    return lambda n: Outcome(status=status, latency=0.01)


def probe(config, rule):
    clock = FakeClock()
    transport = ScriptedTransport(rule)
    return Probe(config, transport=transport, clock=clock.time,
                 sleep=clock.sleep), transport, clock


def make_probe_result(stop_reason):
    """A minimal ProbeResult for pinning exit_code's mapping in isolation."""
    return ProbeResult(
        config=BASE,
        intervals=[],
        stop_reason=stop_reason,
        elapsed=0.0,
        total_sent=0,
        total_completed=0,
        total_success=0,
        total_throttle=0,
        total_server_error=0,
        total_transport_error=0,
        total_other=0,
        peaks=[],
        pauses=[],
        error_cuts=0,
        ceiling=None,
        ceiling_sd=0.0,
        recommended=None,
        first_throttle_rate=None,
        connections_opened=0,
        concurrency_limited=False,
        fatal_message=None,
    )


class StopConditionTests(unittest.TestCase):
    def test_stops_on_max_requests_against_a_clean_server(self):
        p, transport, _ = probe(BASE, always(200))
        result = p.run()
        self.assertIs(result.stop_reason, StopReason.MAX_REQUESTS)
        self.assertGreaterEqual(result.total_sent, BASE.max_requests)

    def test_stops_on_max_seconds(self):
        cfg = dataclasses.replace(BASE, max_requests=10 ** 6, max_seconds=5.0)
        p, _, clock = probe(cfg, always(200))
        result = p.run()
        self.assertIs(result.stop_reason, StopReason.MAX_SECONDS)
        self.assertGreaterEqual(clock.now, 5.0)

    def test_converges_when_every_rate_is_throttled(self):
        # Throttles 70% of requests at ANY rate, so the probe walks down to
        # min_rate and the peaks settle there. This exercises the CONVERGED
        # stop path only — ceiling *accuracy* is Task 8's job.
        def rule(n):
            return Outcome(status=200 if n % 10 < 3 else 429, latency=0.01)

        cfg = dataclasses.replace(BASE, max_requests=10 ** 6, max_seconds=600.0,
                                  tolerance=0.20)
        p, _, _ = probe(cfg, rule)
        result = p.run()
        self.assertIs(result.stop_reason, StopReason.CONVERGED)
        self.assertIsNotNone(result.ceiling)
        self.assertIsNotNone(result.recommended)

    def test_never_exceeds_max_rate(self):
        cfg = dataclasses.replace(BASE, max_requests=10 ** 6, max_seconds=30.0)
        p, _, _ = probe(cfg, always(200))
        result = p.run()
        self.assertTrue(all(s.target_rate <= cfg.max_rate for s, _ in result.intervals))

    def test_reports_no_limit_found_when_never_throttled(self):
        cfg = dataclasses.replace(BASE, max_requests=10 ** 6, max_seconds=30.0)
        p, _, _ = probe(cfg, always(200))
        result = p.run()
        self.assertIsNone(result.ceiling)
        self.assertEqual(result.peaks, [])


class FatalConfigTests(unittest.TestCase):
    def test_all_401_aborts_early(self):
        p, transport, _ = probe(BASE, always(401))
        result = p.run()
        self.assertIs(result.stop_reason, StopReason.FATAL_CONFIG)
        self.assertLess(result.total_sent, 20)
        self.assertIsNotNone(result.fatal_message)

    def test_all_404_aborts_early(self):
        p, _, _ = probe(BASE, always(404))
        self.assertIs(p.run().stop_reason, StopReason.FATAL_CONFIG)

    def test_all_transport_errors_abort_early(self):
        rule = lambda n: Outcome(status=None, latency=0.0, error="refused")
        p, _, _ = probe(BASE, rule)
        self.assertIs(p.run().stop_reason, StopReason.FATAL_CONFIG)

    def test_mixed_success_does_not_abort(self):
        def rule(n):
            return Outcome(status=401 if n % 2 else 200, latency=0.01)

        p, _, _ = probe(BASE, rule)
        self.assertIsNot(p.run().stop_reason, StopReason.FATAL_CONFIG)

    def test_throttles_never_look_fatal(self):
        p, _, _ = probe(BASE, always(429))
        self.assertIsNot(p.run().stop_reason, StopReason.FATAL_CONFIG)


class LifecycleTests(unittest.TestCase):
    def test_transport_started_and_stopped(self):
        p, transport, _ = probe(BASE, always(200))
        p.run()
        self.assertTrue(transport.started)
        self.assertTrue(transport.stopped)

    def test_totals_are_tallied(self):
        def rule(n):
            return Outcome(status=200 if n % 4 else 429, latency=0.01)

        p, _, _ = probe(BASE, rule)
        result = p.run()
        self.assertEqual(result.total_success + result.total_throttle
                         + result.total_server_error + result.total_transport_error
                         + result.total_other,
                         result.total_completed)

    def test_totals_reconcile_with_unbucketed_statuses(self):
        # 401s fall outside 2xx / throttle / 5xx / transport, so they must land
        # in `other` rather than vanishing from the breakdown.
        def rule(n):
            return Outcome(status=401 if n % 2 else 200, latency=0.01)

        p, _, _ = probe(BASE, rule)
        result = p.run()
        self.assertEqual(result.total_success + result.total_throttle
                         + result.total_server_error + result.total_transport_error
                         + result.total_other,
                         result.total_completed)
        self.assertGreater(result.total_other, 0)

    def test_concurrency_limited_flag(self):
        class Backed(ScriptedTransport):
            def backlog(self):
                return 5

        clock = FakeClock()
        transport = Backed(always(200))
        result = Probe(BASE, transport=transport, clock=clock.time,
                       sleep=clock.sleep).run()
        self.assertTrue(result.concurrency_limited)

    def test_pause_is_honored_and_costs_wall_clock(self):
        cfg = dataclasses.replace(BASE, max_requests=40, max_retry_after=5.0)
        rule = lambda n: Outcome(status=429, latency=0.01, retry_after=3.0)
        p, _, clock = probe(cfg, rule)
        result = p.run()
        self.assertGreater(len(result.pauses), 0)
        self.assertGreater(clock.now, len(result.pauses) * 3.0 - 0.001)


class ExitCodeTests(unittest.TestCase):
    def test_exit_code_maps_stop_reason(self):
        self.assertEqual(make_probe_result(StopReason.CONVERGED).exit_code, 0)
        self.assertEqual(make_probe_result(StopReason.MAX_REQUESTS).exit_code, 1)
        self.assertEqual(make_probe_result(StopReason.MAX_SECONDS).exit_code, 1)
        self.assertEqual(make_probe_result(StopReason.FATAL_CONFIG).exit_code, 3)


if __name__ == "__main__":
    unittest.main()
