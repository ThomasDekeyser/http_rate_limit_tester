import csv
import dataclasses
import os
import tempfile
import unittest

from rps_probe import (
    Action,
    Decision,
    IntervalStats,
    Outcome,
    ProbeConfig,
    ProbeResult,
    StopReason,
    build_parser,
    config_from_args,
    main,
    redact_headers,
    render_banner,
    render_table,
    render_verdict,
    write_csv,
)

CFG = ProbeConfig(url="http://example.test/x",
                  headers=(("Authorization", "Bearer supersecret"),))


def make_result(**overrides):
    stats = IntervalStats(index=1, target_rate=40.0, sent=40,
                          outcomes=(Outcome(status=200, latency=0.1),
                                    Outcome(status=429, latency=0.2,
                                            retry_after=2.0)),
                          backlog=0)
    decision = Decision(rate=20.0, action=Action.THROTTLE_CUT, pause=2.0)
    defaults = dict(
        config=CFG, intervals=[(stats, decision)],
        stop_reason=StopReason.CONVERGED, elapsed=12.5,
        total_sent=40, total_completed=2, total_success=1, total_throttle=1,
        total_server_error=0, total_transport_error=0, total_other=0,
        peaks=[40.0, 42.0, 41.0], pauses=[2.0], error_cuts=0,
        ceiling=41.0, ceiling_sd=0.8, recommended=36.9,
        first_throttle_rate=44.0, connections_opened=32,
        concurrency_limited=False, fatal_message=None)
    defaults.update(overrides)
    return ProbeResult(**defaults)


class RedactionTests(unittest.TestCase):
    def test_names_kept_values_hidden(self):
        rendered = redact_headers(CFG.headers)
        self.assertIn("Authorization", rendered)
        self.assertNotIn("supersecret", rendered)

    def test_no_headers(self):
        self.assertEqual(redact_headers(()), "none")

    def test_banner_never_leaks_a_header_value(self):
        self.assertNotIn("supersecret", render_banner(CFG))

    def test_banner_shows_method_url_and_caps(self):
        banner = render_banner(CFG)
        self.assertIn("GET", banner)
        self.assertIn("http://example.test/x", banner)
        self.assertIn("200", banner)  # max rate
        self.assertIn("500", banner)  # max requests


class TableTests(unittest.TestCase):
    def test_has_a_row_per_interval(self):
        table = render_table(make_result())
        self.assertIn("interval", table)
        self.assertIn("40.0", table)
        self.assertIn(Action.THROTTLE_CUT.value, table)


class VerdictTests(unittest.TestCase):
    def test_converged_verdict_reports_both_numbers(self):
        verdict = render_verdict(make_result())
        self.assertIn("41.0", verdict)
        self.assertIn("36.9", verdict)
        self.assertIn("Result                Converged", verdict)

    def test_no_limit_found(self):
        verdict = render_verdict(make_result(
            stop_reason=StopReason.MAX_REQUESTS, peaks=[], ceiling=None,
            recommended=None, first_throttle_rate=None, total_throttle=0))
        self.assertIn("no rate limit", verdict.lower())

    def test_unconverged_with_peaks_is_flagged_provisional(self):
        verdict = render_verdict(make_result(stop_reason=StopReason.MAX_SECONDS))
        self.assertIn("provisional", verdict.lower())

    def test_concurrency_limited_warning(self):
        self.assertIn("concurrency", render_verdict(
            make_result(concurrency_limited=True)).lower())

    def test_fatal_message_shown(self):
        verdict = render_verdict(make_result(
            stop_reason=StopReason.FATAL_CONFIG,
            fatal_message="every request failed: check auth"))
        self.assertIn("check auth", verdict)

    def test_error_cuts_reported_separately_from_throttles(self):
        self.assertIn("error-driven", render_verdict(
            make_result(error_cuts=3)).lower())

    def test_requests_line_includes_the_other_bucket(self):
        # The `other` bucket exists so the breakdown reconciles against
        # total_completed; if the renderer drops it, a 401 storm silently
        # disappears from the verdict again.
        verdict = render_verdict(make_result(total_completed=3, total_other=1))
        self.assertIn("other 1", verdict)

    def test_fatal_message_is_scrubbed_of_header_values(self):
        verdict = render_verdict(make_result(
            stop_reason=StopReason.FATAL_CONFIG,
            fatal_message="ValueError: Invalid header value 'Bearer supersecret'"))
        self.assertNotIn("supersecret", verdict)
        self.assertIn("<redacted>", verdict)


class CsvTests(unittest.TestCase):
    def test_writes_expected_columns(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "out.csv")
            write_csv(make_result(), path)
            with open(path, newline="") as handle:
                rows = list(csv.DictReader(handle))
        self.assertEqual(len(rows), 1)
        for column in ("interval", "target_rate", "sent", "completed", "success",
                       "throttle", "server_error", "transport_error", "p50_ms",
                       "p95_ms", "action", "new_rate", "pause", "backlog"):
            self.assertIn(column, rows[0])
        self.assertEqual(rows[0]["interval"], "1")
        self.assertEqual(rows[0]["action"], Action.THROTTLE_CUT.value)

    def test_csv_contains_no_header_values(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "out.csv")
            write_csv(make_result(), path)
            self.assertNotIn("supersecret", open(path).read())


class MainTests(unittest.TestCase):
    def test_bad_arguments_exit_2(self):
        with self.assertRaises(SystemExit) as caught:
            main(["http://example.test/x", "--beta", "1.0"])
        self.assertEqual(caught.exception.code, 2)

    def test_bad_header_exits_2(self):
        with self.assertRaises(SystemExit) as caught:
            main(["http://example.test/x", "--header", "nocolon"])
        self.assertEqual(caught.exception.code, 2)

    def test_bad_scheme_exits_2(self):
        with self.assertRaises(SystemExit) as caught:
            main(["ftp://example.test/x"])
        self.assertEqual(caught.exception.code, 2)


if __name__ == "__main__":
    unittest.main()
