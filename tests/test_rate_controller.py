import unittest

from rps_probe import (
    Action,
    IntervalStats,
    Outcome,
    Phase,
    ProbeConfig,
    RateController,
)

CFG = ProbeConfig(start_rate=10.0, min_rate=1.0, max_rate=200.0, beta=0.5,
                  alpha_fraction=0.05, tolerance=0.10, safety_factor=0.90,
                  error_threshold=0.10, max_retry_after=10.0,
                  convergence_peaks=3)


def stats(rate, *, ok=0, throttle=0, server_error=0, transport_error=0,
          retry_after=None, index=1, sent=None, backlog=0):
    outcomes = []
    outcomes += [Outcome(status=200, latency=0.05) for _ in range(ok)]
    outcomes += [Outcome(status=429, latency=0.05, retry_after=retry_after)
                 for _ in range(throttle)]
    outcomes += [Outcome(status=500, latency=0.05) for _ in range(server_error)]
    outcomes += [Outcome(status=None, latency=0.05, error="boom")
                 for _ in range(transport_error)]
    return IntervalStats(index=index, target_rate=rate,
                         sent=sent if sent is not None else len(outcomes),
                         outcomes=tuple(outcomes), backlog=backlog)


class SlowStartTests(unittest.TestCase):
    def test_starts_at_start_rate(self):
        self.assertEqual(RateController(CFG).rate, 10.0)
        self.assertIs(RateController(CFG).phase, Phase.SLOW_START)

    def test_clean_interval_grows_by_the_slow_start_factor(self):
        c = RateController(CFG)
        d = c.observe(stats(10.0, ok=10))
        self.assertEqual(d.rate, 15.0)
        self.assertIs(d.action, Action.SLOW_START)
        self.assertEqual(c.rate, 15.0)

    def test_slow_start_growth_stops_at_max_rate(self):
        c = RateController(dataclasses_replace(CFG, start_rate=150.0))
        d = c.observe(stats(150.0, ok=10))
        self.assertEqual(d.rate, 200.0)

    def test_start_rate_below_min_is_raised(self):
        c = RateController(dataclasses_replace(CFG, start_rate=10.0, min_rate=20.0,
                                               max_rate=200.0))
        self.assertEqual(c.rate, 20.0)


class ThrottleTests(unittest.TestCase):
    def test_throttle_records_peak_halves_rate_and_switches_phase(self):
        c = RateController(CFG)
        d = c.observe(stats(80.0, ok=70, throttle=10))
        self.assertIs(d.action, Action.THROTTLE_CUT)
        self.assertEqual(c.peaks, [80.0])
        self.assertEqual(d.rate, 5.0)  # start_rate 10 * beta 0.5
        self.assertIs(c.phase, Phase.AIMD)
        self.assertEqual(c.first_throttle_rate, 80.0)

    def test_alpha_derived_from_first_throttle_rate(self):
        c = RateController(CFG)
        c.observe(stats(80.0, ok=70, throttle=10))
        self.assertEqual(c.alpha, 4.0)  # 0.05 * 80

    def test_alpha_has_a_floor_of_one(self):
        c = RateController(CFG)
        c.observe(stats(10.0, ok=9, throttle=1))
        self.assertEqual(c.alpha, 1.0)  # 0.05 * 10 = 0.5, floored

    def test_503_treated_as_throttle(self):
        c = RateController(CFG)
        s = IntervalStats(index=1, target_rate=40.0, sent=10,
                          outcomes=(Outcome(status=503, latency=0.1),), backlog=0)
        d = c.observe(s)
        self.assertIs(d.action, Action.THROTTLE_CUT)
        self.assertEqual(c.peaks, [40.0])

    def test_post_throttle_clean_interval_adds_alpha(self):
        c = RateController(CFG)
        c.observe(stats(80.0, ok=70, throttle=10))   # rate -> 5.0, alpha 4.0
        d = c.observe(stats(5.0, ok=5))
        self.assertIs(d.action, Action.INCREASE)
        self.assertEqual(d.rate, 9.0)

    def test_rate_floors_at_min_rate_under_sustained_throttling(self):
        c = RateController(CFG)
        for _ in range(20):
            c.observe(stats(c.rate, throttle=5))
        self.assertEqual(c.rate, 1.0)

    def test_retry_after_is_capped(self):
        c = RateController(dataclasses_replace(CFG, max_retry_after=3.0))
        d = c.observe(stats(40.0, throttle=2, retry_after=30.0))
        self.assertEqual(d.pause, 3.0)
        self.assertEqual(c.pauses, [3.0])

    def test_no_retry_after_means_no_pause(self):
        c = RateController(CFG)
        self.assertEqual(c.observe(stats(40.0, throttle=2)).pause, 0.0)


class ErrorSignalTests(unittest.TestCase):
    def test_errors_below_threshold_do_not_cut(self):
        c = RateController(CFG)
        d = c.observe(stats(10.0, ok=95, server_error=5))  # 5% < 10%
        self.assertIs(d.action, Action.SLOW_START)
        self.assertEqual(d.rate, 15.0)

    def test_errors_above_threshold_cut_the_rate(self):
        c = RateController(CFG)
        d = c.observe(stats(10.0, ok=70, server_error=30))
        self.assertIs(d.action, Action.ERROR_CUT)
        self.assertEqual(d.rate, 5.0)
        self.assertIs(c.phase, Phase.AIMD)
        self.assertEqual(c.error_cuts, 1)

    def test_error_cut_records_no_peak(self):
        c = RateController(CFG)
        c.observe(stats(10.0, ok=70, server_error=30))
        self.assertEqual(c.peaks, [])

    def test_transport_errors_count_toward_the_threshold(self):
        c = RateController(CFG)
        d = c.observe(stats(10.0, ok=70, transport_error=30))
        self.assertIs(d.action, Action.ERROR_CUT)


class HoldTests(unittest.TestCase):
    def test_zero_completions_holds_the_rate(self):
        c = RateController(CFG)
        d = c.observe(stats(10.0, sent=10))
        self.assertIs(d.action, Action.HOLD)
        self.assertEqual(d.rate, 10.0)
        self.assertIs(c.phase, Phase.SLOW_START)


class ConvergenceTests(unittest.TestCase):
    def throttle_at(self, controller, rate):
        controller.observe(stats(rate, ok=1, throttle=1))

    def test_not_converged_before_enough_peaks(self):
        c = RateController(CFG)
        self.throttle_at(c, 40.0)
        self.throttle_at(c, 41.0)
        self.assertFalse(c.observe(stats(c.rate, ok=1)).converged)

    def test_converges_on_three_close_peaks(self):
        c = RateController(CFG)
        for rate in (40.0, 42.0, 41.0):
            self.throttle_at(c, rate)
        self.assertTrue(c.observe(stats(c.rate, ok=1)).converged)

    def test_does_not_converge_on_spread_peaks(self):
        c = RateController(CFG)
        for rate in (80.0, 40.0, 44.0):
            self.throttle_at(c, rate)
        self.assertFalse(c.observe(stats(c.rate, ok=1)).converged)

    def test_stale_peak_ages_out_of_the_window(self):
        c = RateController(CFG)
        for rate in (80.0, 40.0, 44.0, 42.0):
            self.throttle_at(c, rate)
        self.assertTrue(c.observe(stats(c.rate, ok=1)).converged)

    def test_ceiling_is_mean_of_window(self):
        c = RateController(CFG)
        for rate in (40.0, 42.0, 41.0):
            self.throttle_at(c, rate)
        self.assertAlmostEqual(c.ceiling(), 41.0)
        self.assertAlmostEqual(c.recommended(), 41.0 * 0.90)

    def test_ceiling_is_none_without_peaks(self):
        c = RateController(CFG)
        self.assertIsNone(c.ceiling())
        self.assertIsNone(c.recommended())

    def test_ceiling_sd_reported(self):
        c = RateController(CFG)
        for rate in (40.0, 42.0, 41.0):
            self.throttle_at(c, rate)
        self.assertGreater(c.ceiling_sd(), 0.0)


def dataclasses_replace(cfg, **kwargs):
    import dataclasses
    return dataclasses.replace(cfg, **kwargs)


if __name__ == "__main__":
    unittest.main()
