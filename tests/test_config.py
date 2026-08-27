import unittest

from rps_probe import (
    ProbeConfig,
    build_parser,
    config_from_args,
    parse_header,
    validate_config,
)


class ParseHeaderTests(unittest.TestCase):
    def test_splits_on_first_colon(self):
        self.assertEqual(parse_header("Accept: application/json"),
                         ("Accept", "application/json"))

    def test_keeps_colons_in_value(self):
        self.assertEqual(parse_header("X-Trace: a:b:c"), ("X-Trace", "a:b:c"))

    def test_rejects_missing_colon(self):
        with self.assertRaises(ValueError):
            parse_header("Authorization Bearer xyz")

    def test_rejects_empty_name(self):
        with self.assertRaises(ValueError):
            parse_header(": value")

    def test_rejects_newline_in_value(self):
        with self.assertRaises(ValueError):
            parse_header("Authorization: Bearer abc\ndef")

    def test_rejects_carriage_return_in_value(self):
        with self.assertRaises(ValueError):
            parse_header("Authorization: Bearer abc\rdef")

    def test_illegal_value_error_does_not_echo_the_value(self):
        with self.assertRaises(ValueError) as caught:
            parse_header("Authorization: Bearer supersecret\nevil")
        self.assertNotIn("supersecret", str(caught.exception))


class ConfigDefaultTests(unittest.TestCase):
    def test_defaults_match_spec(self):
        cfg = ProbeConfig()
        self.assertEqual(cfg.start_rate, 5.0)
        self.assertEqual(cfg.min_rate, 1.0)
        self.assertEqual(cfg.max_rate, 200.0)
        self.assertEqual(cfg.beta, 0.5)
        self.assertEqual(cfg.interval, 1.0)
        self.assertEqual(cfg.max_concurrency, 32)
        self.assertEqual(cfg.max_requests, 500)
        self.assertEqual(cfg.max_seconds, 120.0)
        self.assertEqual(cfg.tolerance, 0.10)
        self.assertEqual(cfg.safety_factor, 0.90)
        self.assertEqual(cfg.error_threshold, 0.10)
        self.assertEqual(cfg.max_retry_after, 10.0)
        self.assertEqual(cfg.timeout, 10.0)
        self.assertEqual(cfg.convergence_peaks, 3)
        self.assertEqual(cfg.alpha_fraction, 0.05)


class ValidateConfigTests(unittest.TestCase):
    def test_accepts_defaults(self):
        validate_config(ProbeConfig())

    def test_rejects_beta_of_one(self):
        with self.assertRaisesRegex(ValueError, "beta"):
            validate_config(ProbeConfig(beta=1.0))

    def test_rejects_max_rate_below_min_rate(self):
        with self.assertRaisesRegex(ValueError, "max-rate"):
            validate_config(ProbeConfig(min_rate=10.0, max_rate=5.0))

    def test_rejects_start_rate_above_max_rate(self):
        with self.assertRaisesRegex(ValueError, "start-rate"):
            validate_config(ProbeConfig(start_rate=500.0))

    def test_rejects_zero_interval(self):
        with self.assertRaisesRegex(ValueError, "interval"):
            validate_config(ProbeConfig(interval=0.0))

    def test_rejects_zero_concurrency(self):
        with self.assertRaisesRegex(ValueError, "max-concurrency"):
            validate_config(ProbeConfig(max_concurrency=0))

    def test_rejects_safety_factor_above_one(self):
        with self.assertRaisesRegex(ValueError, "safety-factor"):
            validate_config(ProbeConfig(safety_factor=1.5))

    def test_rejects_control_characters_in_header_values(self):
        cfg = ProbeConfig(url="http://example.test/x",
                          headers=(("Authorization", "Bearer abc\rdef"),))
        with self.assertRaises(ValueError) as caught:
            validate_config(cfg)
        self.assertNotIn("abc", str(caught.exception))


class ParserTests(unittest.TestCase):
    def test_url_is_required_and_defaults_to_get(self):
        args = build_parser().parse_args(["https://example.test/x"])
        self.assertEqual(args.url, "https://example.test/x")
        self.assertEqual(config_from_args(args).method, "GET")

    def test_data_implies_post(self):
        args = build_parser().parse_args(["https://example.test/x", "--data", "{}"])
        cfg = config_from_args(args)
        self.assertEqual(cfg.method, "POST")
        self.assertEqual(cfg.body, b"{}")

    def test_explicit_method_survives_data(self):
        args = build_parser().parse_args(
            ["https://example.test/x", "--data", "{}", "--method", "PUT"])
        self.assertEqual(config_from_args(args).method, "PUT")

    def test_explicit_get_survives_data(self):
        args = build_parser().parse_args(
            ["https://example.test/x", "--data", "{}", "--method", "GET"])
        cfg = config_from_args(args)
        self.assertEqual(cfg.method, "GET")
        self.assertEqual(cfg.body, b"{}")

    def test_repeated_headers_collected(self):
        args = build_parser().parse_args(
            ["https://example.test/x", "--header", "A: 1", "--header", "B: 2"])
        cfg = config_from_args(args)
        self.assertEqual(cfg.headers, (("A", "1"), ("B", "2")))

    def test_rejects_non_http_scheme(self):
        args = build_parser().parse_args(["ftp://example.test/x"])
        with self.assertRaisesRegex(ValueError, "scheme"):
            validate_config(config_from_args(args))

    def test_overrides_are_applied(self):
        args = build_parser().parse_args(
            ["https://example.test/x", "--max-rate", "50", "--beta", "0.8"])
        cfg = config_from_args(args)
        self.assertEqual(cfg.max_rate, 50.0)
        self.assertEqual(cfg.beta, 0.8)


if __name__ == "__main__":
    unittest.main()
