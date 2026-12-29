import os
from types import SimpleNamespace
from unittest import TestCase, mock

import requests

import dexter_pulse402
from DexAI.trust_factor import Analyzer

KEY = "p402_test_key"
PROFILE = {
    "wallet": "creator",
    "n_launches": 41,
    "n_graduated": 0,
    "grad_rate": 0,
    "serial_launcher": True,
    "risk_label": "SERIAL_LOW_GRAD",
    "reasons": ["not stored"],
}


def response(status, payload=None):
    return SimpleNamespace(status_code=status, json=lambda: payload)


def board(count=1):
    return {f"creator{i}": {"performance_score": float(count - i)} for i in range(count)}


class Pulse402Tests(TestCase):
    def setUp(self):
        dexter_pulse402._cache.clear()
        env = mock.patch.dict(os.environ, {"PULSE402_API_KEY": KEY})
        env.start()
        self.addCleanup(env.stop)
        get = mock.patch.object(dexter_pulse402.requests, "get", return_value=response(200, PROFILE))
        self.get = get.start()
        self.addCleanup(get.stop)

    def test_no_key_makes_no_request_and_leaves_entries_unchanged(self):
        os.environ["PULSE402_API_KEY"] = ""
        leaderboard = board()
        dexter_pulse402.add_pulse402_reputation(leaderboard)
        self.get.assert_not_called()
        self.assertEqual(leaderboard, board())
        self.assertEqual(dexter_pulse402.format_pulse402(leaderboard["creator0"]), "")

    def test_top_creators_are_enriched_once_and_cached(self):
        first, second = board(12), board(12)
        dexter_pulse402.add_pulse402_reputation(first)
        dexter_pulse402.add_pulse402_reputation(second)
        self.assertEqual(self.get.call_count, 10)
        self.assertEqual(first, second)
        self.assertNotIn("pulse402", first["creator10"])
        self.assertNotIn("reasons", first["creator0"]["pulse402"])
        self.assertEqual(self.get.call_args.kwargs["headers"]["X-API-Key"], KEY)
        self.assertFalse(self.get.call_args.kwargs["allow_redirects"])
        self.assertEqual(
            dexter_pulse402.format_pulse402(first["creator0"]),
            "SERIAL_LOW_GRAD, launches=41, graduated=0 (0.0%), serial=yes",
        )

    def test_unknown_creator_is_cached_without_a_field(self):
        self.get.return_value = response(404)
        leaderboard = board()
        dexter_pulse402.add_pulse402_reputation(leaderboard)
        dexter_pulse402.add_pulse402_reputation(leaderboard)
        self.assertEqual(self.get.call_count, 1)
        self.assertEqual(leaderboard, board())

    def test_failures_log_one_line_without_the_key(self):
        failures = (
            requests.Timeout(f"timed out {KEY}"),
            requests.exceptions.InvalidHeader(f"bad header {KEY}"),
            ValueError("not json"),
            response(402),
            response(429),
        )
        for failure in failures:
            with self.subTest(failure=failure):
                self.get.reset_mock()
                self.get.side_effect = [failure]
                leaderboard = board(3)
                with self.assertLogs(level="WARNING") as logs:
                    dexter_pulse402.add_pulse402_reputation(leaderboard)
                self.assertEqual(self.get.call_count, 1)
                self.assertEqual(len(logs.output), 1)
                self.assertNotIn(KEY, logs.output[0])
                self.assertEqual(leaderboard, board(3))

    def test_time_budget_stops_new_requests(self):
        with mock.patch.object(dexter_pulse402, "PASS_BUDGET_SECONDS", 0):
            dexter_pulse402.add_pulse402_reputation(board(3))
        self.get.assert_not_called()

    def test_leaderboard_keeps_metrics_and_gains_one_field(self):
        with mock.patch("DexAI.trust_factor.get_solana_price_usd", return_value="100"):
            analyzer = Analyzer("unused")
        analyzer.analyze_top_creators_sync([
            {
                "mint_id": "mint",
                "owner": "creator",
                "holders": {},
                "price_history": {"1": "0.000001", "2": "0.000003"},
                "tx_counts": {"swaps": 5},
                "peak_market_cap": 10000,
                "final_market_cap": 9000,
                "final_ohlc": {"open": 0.000001, "high": 0.000003},
                "creation_time": "1",
            }
        ])

        os.environ["PULSE402_API_KEY"] = ""
        without = analyzer.process_results()
        os.environ["PULSE402_API_KEY"] = KEY
        with self.assertLogs(level="INFO") as logs:
            enriched = analyzer.process_results()

        self.assertIn("creator", without)
        self.assertEqual(enriched["creator"].pop("pulse402")["n_launches"], 41)
        self.assertEqual(enriched, without)
        self.assertTrue(any("Pulse402 Deployer: SERIAL_LOW_GRAD" in line for line in logs.output))
