import time
import unittest

from rps_probe import ProbeConfig, Target, ThreadedTransport
from tests.fake_server import running_server


def drain(transport, expected, timeout=10.0):
    """Collect outcomes until `expected` have arrived or the timeout expires."""
    collected = []
    deadline = time.monotonic() + timeout
    while len(collected) < expected and time.monotonic() < deadline:
        collected.extend(transport.poll())
        if len(collected) < expected:
            time.sleep(0.01)
    return collected


class TargetTests(unittest.TestCase):
    def test_request_path_includes_query(self):
        target = Target.from_config(ProbeConfig(url="http://h/a/b?x=1&y=2"))
        self.assertEqual(target.request_path, "/a/b?x=1&y=2")

    def test_empty_path_becomes_root(self):
        self.assertEqual(Target.from_config(ProbeConfig(url="http://h")).request_path, "/")

    def test_issues_a_real_request(self):
        with running_server(mode="unlimited") as (url, state):
            target = Target.from_config(ProbeConfig(url=url, timeout=5.0))
            conn = target.connect()
            try:
                outcome = target.issue(conn)
            finally:
                conn.close()
        self.assertEqual(outcome.status, 200)
        self.assertGreater(outcome.latency, 0.0)
        self.assertEqual(state.requests, 1)

    def test_sends_headers_and_body(self):
        with running_server(mode="unlimited") as (url, _state):
            cfg = ProbeConfig(url=url, method="POST", body=b'{"a":1}',
                              headers=(("X-Probe", "yes"),), timeout=5.0)
            target = Target.from_config(cfg)
            conn = target.connect()
            try:
                self.assertEqual(target.issue(conn).status, 200)
            finally:
                conn.close()

    def test_parses_retry_after_from_429(self):
        with running_server(mode="limit", rate=1.0, burst=1.0) as (url, _state):
            target = Target.from_config(ProbeConfig(url=url, timeout=5.0))
            conn = target.connect()
            try:
                first = target.issue(conn)
                second = target.issue(conn)
            finally:
                conn.close()
        self.assertEqual(first.status, 200)
        self.assertEqual(second.status, 429)
        self.assertIsNotNone(second.retry_after)

    def test_connection_refused_is_a_transport_error(self):
        with running_server(mode="unlimited") as (url, _state):
            pass  # server is now shut down, port is closed
        target = Target.from_config(ProbeConfig(url=url, timeout=1.0))
        try:
            conn = target.connect()
            outcome = target.issue(conn)
        except OSError:
            self.skipTest("connect() raised before issue(); covered by worker test")
        self.assertTrue(outcome.is_transport_error)
        self.assertIsNotNone(outcome.error)


class ThreadedTransportTests(unittest.TestCase):
    def test_delivers_one_outcome_per_submit(self):
        with running_server(mode="unlimited") as (url, state):
            transport = ThreadedTransport(Target.from_config(
                ProbeConfig(url=url, timeout=5.0)), size=4)
            transport.start()
            try:
                for _ in range(12):
                    transport.submit()
                outcomes = drain(transport, 12)
            finally:
                transport.stop()
        self.assertEqual(len(outcomes), 12)
        self.assertTrue(all(o.status == 200 for o in outcomes))
        self.assertEqual(state.requests, 12)

    def test_reuses_connections_via_keep_alive(self):
        with running_server(mode="unlimited") as (url, state):
            transport = ThreadedTransport(Target.from_config(
                ProbeConfig(url=url, timeout=5.0)), size=3)
            transport.start()
            try:
                for _ in range(30):
                    transport.submit()
                drain(transport, 30)
            finally:
                transport.stop()
        self.assertEqual(state.requests, 30)
        # 3 workers, 30 requests: connection count must track workers, not requests.
        self.assertLessEqual(state.connections, 6)
        self.assertLessEqual(transport.connections_opened, 6)

    def test_outstanding_returns_to_zero(self):
        with running_server(mode="unlimited") as (url, _state):
            transport = ThreadedTransport(Target.from_config(
                ProbeConfig(url=url, timeout=5.0)), size=2)
            transport.start()
            try:
                for _ in range(5):
                    transport.submit()
                self.assertGreater(transport.outstanding(), 0)
                drain(transport, 5)
                self.assertEqual(transport.outstanding(), 0)
            finally:
                transport.stop()

    def test_poll_is_non_blocking_when_empty(self):
        with running_server(mode="unlimited") as (url, _state):
            transport = ThreadedTransport(Target.from_config(
                ProbeConfig(url=url, timeout=5.0)), size=1)
            transport.start()
            try:
                started = time.monotonic()
                self.assertEqual(transport.poll(), [])
                self.assertLess(time.monotonic() - started, 0.5)
            finally:
                transport.stop()

    def test_survives_a_dead_target(self):
        with running_server(mode="unlimited") as (url, _state):
            pass  # closed
        transport = ThreadedTransport(Target.from_config(
            ProbeConfig(url=url, timeout=1.0)), size=2)
        transport.start()
        try:
            for _ in range(4):
                transport.submit()
            outcomes = drain(transport, 4)
        finally:
            transport.stop()
        self.assertEqual(len(outcomes), 4)
        self.assertTrue(all(o.is_transport_error for o in outcomes))

    def test_connections_opened_counts_only_accepted_connections(self):
        with running_server(mode="unlimited") as (url, _state):
            pass  # server closed; every attempt will fail at the handshake
        transport = ThreadedTransport(Target.from_config(
            ProbeConfig(url=url, timeout=1.0)), size=2)
        transport.start()
        try:
            for _ in range(4):
                transport.submit()
            outcomes = drain(transport, 4)
        finally:
            transport.stop()
        self.assertTrue(all(o.is_transport_error for o in outcomes))
        self.assertEqual(transport.connections_opened, 0)

    def test_stop_abandons_queued_work(self):
        with running_server(mode="unlimited") as (url, state):
            transport = ThreadedTransport(Target.from_config(
                ProbeConfig(url=url, timeout=5.0)), size=1)
            transport.start()
            for _ in range(50):
                transport.submit()
            transport.stop()
            settled = state.requests
        self.assertLess(settled, 50)
        self.assertEqual(transport.backlog(), 0)
        for worker in transport.workers:
            self.assertFalse(worker.is_alive())


if __name__ == "__main__":
    unittest.main()
