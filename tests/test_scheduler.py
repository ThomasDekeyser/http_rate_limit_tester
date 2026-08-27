import unittest

from rps_probe import Outcome, Scheduler


class FakeClock:
    """Virtual time: sleep() advances the clock instead of blocking."""

    def __init__(self):
        self.now = 1000.0
        self.slept: list[float] = []

    def time(self):
        return self.now

    def sleep(self, seconds):
        if seconds > 0:
            self.slept.append(seconds)
            self.now += seconds


class FakeTransport:
    """Completes every submitted request instantly with a canned outcome."""

    def __init__(self, response=None, complete=True):
        self.response = response or Outcome(status=200, latency=0.01)
        self.complete = complete
        self.submitted = 0
        self.pending: list[Outcome] = []
        self._received = 0

    def submit(self):
        self.submitted += 1
        if self.complete:
            self.pending.append(self.response)

    def poll(self):
        out, self.pending = self.pending, []
        self._received += len(out)
        return out

    def outstanding(self):
        return self.submitted - self._received - len(self.pending)

    def backlog(self):
        return 0


class SendCountTests(unittest.TestCase):
    def run_one(self, rate, duration=1.0, transport=None):
        clock = FakeClock()
        transport = transport or FakeTransport()
        scheduler = Scheduler(transport, clock=clock.time, sleep=clock.sleep)
        stats = scheduler.run_interval(1, rate, duration)
        return stats, transport, clock

    def test_sends_rate_times_duration(self):
        stats, transport, _ = self.run_one(10.0, 1.0)
        self.assertEqual(transport.submitted, 10)
        self.assertEqual(stats.sent, 10)

    def test_fractional_rate_still_sends_at_least_one(self):
        stats, transport, _ = self.run_one(0.4, 1.0)
        self.assertEqual(transport.submitted, 1)
        self.assertEqual(stats.sent, 1)

    def test_short_interval_scales_the_count(self):
        _, transport, _ = self.run_one(40.0, 0.25)
        self.assertEqual(transport.submitted, 10)

    def test_records_target_rate_and_index(self):
        stats, _, _ = self.run_one(17.0)
        self.assertEqual(stats.target_rate, 17.0)
        self.assertEqual(stats.index, 1)


class PacingTests(unittest.TestCase):
    def test_interval_consumes_exactly_its_duration(self):
        clock = FakeClock()
        scheduler = Scheduler(FakeTransport(), clock=clock.time, sleep=clock.sleep)
        started = clock.now
        scheduler.run_interval(1, 4.0, 1.0)
        self.assertAlmostEqual(clock.now - started, 1.0, places=6)

    def test_sends_are_evenly_spaced(self):
        clock = FakeClock()
        scheduler = Scheduler(FakeTransport(), clock=clock.time, sleep=clock.sleep)
        scheduler.run_interval(1, 4.0, 1.0)
        # 4 sends in 1.0s: three 0.25s gaps between sends, then the tail.
        self.assertTrue(all(abs(s - 0.25) < 1e-9 for s in clock.slept), clock.slept)


class AccountingTests(unittest.TestCase):
    def test_collects_completed_outcomes(self):
        clock = FakeClock()
        transport = FakeTransport()
        scheduler = Scheduler(transport, clock=clock.time, sleep=clock.sleep)
        stats = scheduler.run_interval(1, 5.0, 1.0)
        self.assertEqual(stats.completed, 5)
        self.assertEqual(stats.successes, 5)

    def test_in_flight_requests_are_not_counted(self):
        clock = FakeClock()
        transport = FakeTransport(complete=False)
        scheduler = Scheduler(transport, clock=clock.time, sleep=clock.sleep)
        stats = scheduler.run_interval(1, 5.0, 1.0)
        self.assertEqual(stats.sent, 5)
        self.assertEqual(stats.completed, 0)

    def test_backlog_is_reported(self):
        class Backed(FakeTransport):
            def backlog(self):
                return 7

        clock = FakeClock()
        scheduler = Scheduler(Backed(), clock=clock.time, sleep=clock.sleep)
        self.assertEqual(scheduler.run_interval(1, 3.0, 1.0).backlog, 7)


class DrainTests(unittest.TestCase):
    def test_drain_returns_late_outcomes(self):
        clock = FakeClock()
        transport = FakeTransport(complete=False)
        scheduler = Scheduler(transport, clock=clock.time, sleep=clock.sleep)
        scheduler.run_interval(1, 3.0, 1.0)
        transport.pending = [Outcome(status=200, latency=0.01)] * 3
        self.assertEqual(len(scheduler.drain(5.0)), 3)

    def test_drain_gives_up_at_the_timeout(self):
        clock = FakeClock()
        transport = FakeTransport(complete=False)
        scheduler = Scheduler(transport, clock=clock.time, sleep=clock.sleep)
        scheduler.run_interval(1, 3.0, 1.0)
        self.assertEqual(scheduler.drain(0.5), [])


if __name__ == "__main__":
    unittest.main()
