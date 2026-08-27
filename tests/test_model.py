import datetime
import email.utils
import unittest

from rps_probe import (
    Action,
    Decision,
    IntervalStats,
    Outcome,
    parse_retry_after,
    percentile,
)


def ok(latency=0.1):
    return Outcome(status=200, latency=latency)


class PercentileTests(unittest.TestCase):
    def test_empty_is_zero(self):
        self.assertEqual(percentile([], 0.5), 0.0)

    def test_single_value(self):
        self.assertEqual(percentile([4.0], 0.95), 4.0)

    def test_median_of_odd_count(self):
        self.assertEqual(percentile([1.0, 2.0, 3.0], 0.5), 2.0)

    def test_interpolates(self):
        self.assertAlmostEqual(percentile([1.0, 2.0], 0.5), 1.5)

    def test_p95_picks_high_end(self):
        values = [float(n) for n in range(1, 101)]
        self.assertAlmostEqual(percentile(values, 0.95), 95.05, places=2)


class ParseRetryAfterTests(unittest.TestCase):
    def test_none_and_blank(self):
        self.assertIsNone(parse_retry_after(None))
        self.assertIsNone(parse_retry_after("   "))

    def test_integer_seconds(self):
        self.assertEqual(parse_retry_after("5"), 5.0)

    def test_negative_seconds_clamped_to_zero(self):
        self.assertEqual(parse_retry_after("-3"), 0.0)

    def test_http_date_in_the_future(self):
        soon = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=30)
        value = parse_retry_after(email.utils.format_datetime(soon))
        self.assertIsNotNone(value)
        self.assertTrue(20.0 <= value <= 31.0, value)

    def test_http_date_in_the_past_is_zero(self):
        past = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(seconds=30)
        self.assertEqual(parse_retry_after(email.utils.format_datetime(past)), 0.0)

    def test_garbage_is_none(self):
        self.assertIsNone(parse_retry_after("soon-ish"))


class OutcomeTests(unittest.TestCase):
    def test_success(self):
        o = ok()
        self.assertTrue(o.is_success)
        self.assertFalse(o.is_throttle)
        self.assertFalse(o.is_transport_error)

    def test_429_is_throttle_not_server_error(self):
        o = Outcome(status=429, latency=0.1)
        self.assertTrue(o.is_throttle)
        self.assertFalse(o.is_server_error)

    def test_503_is_throttle(self):
        self.assertTrue(Outcome(status=503, latency=0.1).is_throttle)

    def test_500_is_server_error_not_throttle(self):
        o = Outcome(status=500, latency=0.1)
        self.assertTrue(o.is_server_error)
        self.assertFalse(o.is_throttle)

    def test_transport_error_has_no_status(self):
        o = Outcome(status=None, latency=0.1, error="TimeoutError: x")
        self.assertTrue(o.is_transport_error)
        self.assertFalse(o.is_success)
        self.assertFalse(o.is_server_error)

    def test_fatal_config_statuses(self):
        for status in (401, 403, 404):
            self.assertTrue(Outcome(status=status, latency=0.0).is_fatal_config, status)
        self.assertFalse(Outcome(status=200, latency=0.0).is_fatal_config)


class IntervalStatsTests(unittest.TestCase):
    def make(self, outcomes, sent=10, backlog=0):
        return IntervalStats(index=1, target_rate=10.0, sent=sent,
                             outcomes=tuple(outcomes), backlog=backlog)

    def test_counts(self):
        stats = self.make([
            ok(), ok(), ok(),
            Outcome(status=429, latency=0.2, retry_after=2.0),
            Outcome(status=500, latency=0.2),
            Outcome(status=None, latency=0.2, error="boom"),
        ])
        self.assertEqual(stats.completed, 6)
        self.assertEqual(stats.successes, 3)
        self.assertEqual(len(stats.throttles), 1)
        self.assertEqual(stats.server_errors, 1)
        self.assertEqual(stats.transport_errors, 1)

    def test_error_fraction_excludes_throttles(self):
        stats = self.make([ok(), ok(), Outcome(status=429, latency=0.1),
                           Outcome(status=500, latency=0.1)])
        self.assertAlmostEqual(stats.error_fraction, 0.25)

    def test_error_fraction_of_empty_interval_is_zero(self):
        self.assertEqual(self.make([]).error_fraction, 0.0)

    def test_max_retry_after_picks_largest(self):
        stats = self.make([
            Outcome(status=429, latency=0.1, retry_after=1.0),
            Outcome(status=429, latency=0.1, retry_after=4.0),
            Outcome(status=429, latency=0.1, retry_after=None),
        ])
        self.assertEqual(stats.max_retry_after, 4.0)

    def test_max_retry_after_is_none_when_absent(self):
        self.assertIsNone(self.make([Outcome(status=429, latency=0.1)]).max_retry_after)

    def test_latency_ms(self):
        stats = self.make([ok(0.1), ok(0.3)])
        self.assertAlmostEqual(stats.latency_ms(0.5), 200.0)


class DecisionTests(unittest.TestCase):
    def test_defaults(self):
        d = Decision(rate=10.0, action=Action.SLOW_START)
        self.assertEqual(d.pause, 0.0)
        self.assertFalse(d.converged)


if __name__ == "__main__":
    unittest.main()
