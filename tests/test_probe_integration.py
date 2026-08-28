"""Whole-probe tests.

Two layers, on purpose:

* `SimulatedAccuracyTests` runs the real control loop against an in-process
  token bucket on a virtual clock. Fully deterministic, so it can assert the
  spec's +/-20% accuracy criterion without flaking.
* `RealSocketTests` runs the real threaded transport against the real fixture
  server over loopback TCP. Looser bound (30%), because a ThreadingHTTPServer
  adds scheduling jitter, but it proves the sockets, keep-alive, and
  Retry-After handling all work together.
"""
import dataclasses
import time
import unittest

from rps_probe import (
    Probe,
    ProbeConfig,
    SimulatedTransport,
    StopReason,
)
from tests.fake_server import running_server


class VirtualClock:
    def __init__(self):
        self.now = 0.0

    def time(self):
        return self.now

    def sleep(self, seconds):
        if seconds > 0:
            self.now += seconds


# alpha_fraction is small (0.02), smaller than the CLI's own default of 0.05:
# AIMD's step size is alpha_fraction times the *first* throttle rate, and slow
# start always overshoots to roughly 2x the true limit before that first
# throttle fires. At 0.05 the resulting step is coarse enough (~10% of the true
# limit) that each ramp-up interval outruns the simulated bucket's burst debt
# before it has accumulated enough to trigger a throttle, which measurably
# biased the reported ceiling to ~52 rps for a 40 rps limit -- outside the
# +/-20% window. At 0.02 the step is fine enough for the ceiling to land
# inside the window with margin (measured ~44.8 rps).
SIM_CFG = ProbeConfig(
    url="http://simulated.test/x", start_rate=5.0, min_rate=1.0, max_rate=400.0,
    interval=0.25, beta=0.5, alpha_fraction=0.02, tolerance=0.15,
    safety_factor=0.90, convergence_peaks=3, max_requests=100_000,
    max_seconds=300.0, max_concurrency=64)

# A small burst makes the simulated bucket behave as a strict rate limiter. With
# the default capacity (one full second of tokens) a 0.25s control interval is
# absorbed entirely by burst and no limit is discoverable at all. burst=2.0
# (rather than a larger value) also limits how much burst debt the AIMD ramp
# can ride on across successive intervals -- see the alpha_fraction comment
# above; the two knobs were tuned together against measured `result.peaks`.
SIM_BURST = 2.0


class SimulatedAccuracyTests(unittest.TestCase):
    def probe_against(self, limit, config=SIM_CFG):
        clock = VirtualClock()
        transport = SimulatedTransport(rate_limit=limit, burst=SIM_BURST,
                                       clock=clock.time)
        return Probe(config, transport=transport, clock=clock.time,
                     sleep=clock.sleep).run()

    def test_finds_a_40_rps_limit_within_20_percent(self):
        result = self.probe_against(40.0)
        self.assertIs(result.stop_reason, StopReason.CONVERGED)
        self.assertIsNotNone(result.ceiling)
        self.assertGreaterEqual(result.ceiling, 32.0)
        self.assertLessEqual(result.ceiling, 48.0)

    def test_finds_a_150_rps_limit_within_20_percent(self):
        result = self.probe_against(150.0)
        self.assertIs(result.stop_reason, StopReason.CONVERGED)
        self.assertGreaterEqual(result.ceiling, 120.0)
        self.assertLessEqual(result.ceiling, 180.0)

    def test_recommended_is_more_conservative_than_the_ceiling(self):
        # NOT "below the true limit" — the ceiling is biased high by up to alpha,
        # so a 0.90 safety factor does not guarantee landing under the real
        # limit. What the algorithm does guarantee is this.
        result = self.probe_against(40.0)
        self.assertLess(result.recommended, result.ceiling)
        self.assertLessEqual(result.recommended, 48.0)

    def test_slow_start_peak_ages_out_of_the_window(self):
        # The first peak comes from doubling and overshoots badly; the reported
        # ceiling must not be dragged up by it.
        result = self.probe_against(40.0)
        self.assertGreater(max(result.peaks), 48.0)
        self.assertLessEqual(result.ceiling, 48.0)

    def test_unlimited_server_pins_at_max_rate_and_reports_no_limit(self):
        config = dataclasses.replace(SIM_CFG, max_rate=100.0, max_seconds=20.0,
                                     max_requests=100_000)
        result = self.probe_against(None, config)
        self.assertIsNone(result.ceiling)
        self.assertEqual(result.peaks, [])
        self.assertTrue(all(s.target_rate <= 100.0 for s, _ in result.intervals))
        self.assertIn(result.stop_reason,
                      (StopReason.MAX_SECONDS, StopReason.MAX_REQUESTS))
        self.assertEqual(result.exit_code, 1)

    def test_never_exceeds_max_rate(self):
        config = dataclasses.replace(SIM_CFG, max_rate=60.0)
        result = self.probe_against(500.0, config)
        self.assertTrue(all(s.target_rate <= 60.0 for s, _ in result.intervals))


class RealSocketTests(unittest.TestCase):
    def test_end_to_end_against_a_40_rps_server(self):
        config_kwargs = dict(
            start_rate=5.0, min_rate=1.0, max_rate=300.0, interval=0.25,
            beta=0.5, alpha_fraction=0.02, tolerance=0.20, safety_factor=0.90,
            convergence_peaks=3, max_requests=6000, max_seconds=45.0,
            max_concurrency=24, timeout=5.0)
        # burst=2.0 for the same reason as SIM_BURST above: the default
        # one-second burst lets the ramp reach ~160 rps before the bucket
        # empties, and a larger explicit burst (5.0) lets AIMD ramp-up ride on
        # accumulated burst debt and overshoot the reported ceiling.
        with running_server(mode="limit", rate=40.0, burst=2.0) as (url, state):
            result = Probe(ProbeConfig(url=url, **config_kwargs)).run()

        self.assertGreater(state.throttled, 0)
        self.assertIsNotNone(result.ceiling, "probe never observed a limit")
        # Loopback jitter makes a 20% bound flaky; accuracy is pinned by the
        # simulated tests above. This bound proves the real stack works.
        self.assertGreaterEqual(result.ceiling, 28.0)
        self.assertLessEqual(result.ceiling, 52.0)
        # Safety property: never flaky, and the one that actually matters.
        self.assertLess(result.recommended, result.ceiling)

    def test_keep_alive_means_few_connections_for_many_requests(self):
        config = ProbeConfig(
            url="", start_rate=20.0, min_rate=1.0, max_rate=60.0, interval=0.25,
            max_requests=300, max_seconds=20.0, max_concurrency=8, timeout=5.0)
        with running_server(mode="unlimited") as (url, state):
            result = Probe(dataclasses.replace(config, url=url)).run()
        self.assertGreater(state.requests, 100)
        # 8 workers: connections must track the pool, not the request count.
        self.assertLessEqual(state.connections, 24)
        self.assertLess(state.connections, state.requests / 4)

    def test_all_401_exits_3_with_a_diagnosis(self):
        config = ProbeConfig(
            url="", start_rate=5.0, interval=0.25, max_requests=500,
            max_seconds=20.0, max_concurrency=4, timeout=5.0)
        with running_server(mode="always_401") as (url, state):
            result = Probe(dataclasses.replace(config, url=url)).run()
        self.assertIs(result.stop_reason, StopReason.FATAL_CONFIG)
        self.assertEqual(result.exit_code, 3)
        self.assertLess(result.total_sent, 20)
        self.assertIn("auth", result.fatal_message)

    def test_retry_after_pause_suspends_sending(self):
        config = ProbeConfig(
            url="", start_rate=8.0, min_rate=1.0, max_rate=40.0, interval=0.25,
            max_requests=200, max_seconds=25.0, max_concurrency=8,
            max_retry_after=2.0, timeout=5.0)
        with running_server(mode="limit", rate=2.0, burst=2.0) as (url, state):
            started = time.monotonic()
            result = Probe(dataclasses.replace(config, url=url)).run()
            elapsed = time.monotonic() - started

        self.assertGreater(len(result.pauses), 0, "server never sent Retry-After")
        self.assertLessEqual(max(result.pauses), 2.0)
        # Find the largest quiet gap between requests the server actually saw;
        # a honored pause must show up as real silence.
        times = sorted(state.send_times)
        gaps = [b - a for a, b in zip(times, times[1:])]
        self.assertGreater(max(gaps, default=0.0), 0.5)
        self.assertLess(elapsed, 40.0)


if __name__ == "__main__":
    unittest.main()
