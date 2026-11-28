import unittest

from replay import assess, result_summary


def outcome(treatment, control=80):
    return {
        "status": "ok",
        "means_ms": {"control": control, "treatment": treatment},
        "exposures": {"control": 1, "treatment": 1},
    }


def comparison(postgres, clickhouse):
    return {
        "expected_means_ms": {"control": 80, "treatment": 60},
        "warehouses": {
            "PostgreSQL": {"result": postgres},
            "ClickHouse": {"result": clickhouse},
        },
    }


class WarehouseVerdictTest(unittest.TestCase):
    def test_hold_after_non_finite_result_persistence_failure(self):
        verdict, reason = assess(
            comparison(outcome(30), {"status": "invalid_nan_json"})
        )
        self.assertEqual(verdict, "HOLD")
        self.assertIn("could not save it as JSON", reason)

    def test_hold_when_warehouses_agree_on_wrong_value(self):
        verdict, _ = assess(comparison(outcome(40), outcome(40)))
        self.assertEqual(verdict, "HOLD")

    def test_pass_when_warehouse_results_match_the_fixture(self):
        self.assertEqual(assess(comparison(outcome(60), outcome(60)))[0], "PASS")

    def test_pending_response_stays_pending(self):
        def pending(path):
            return {"results": {"last_error_at": None, "payload": None}}

        self.assertIsNone(result_summary(pending, "experiment"))

    def test_empty_metric_payload_is_evidence_of_missing_arms(self):
        def empty(path):
            return {
                "results": {
                    "as_of": "2026-11-28T20:00:00+00:00",
                    "refresh_requested_at": None,
                    "last_error_at": None,
                    "payload": {"metrics": [{"variants": {}}]},
                }
            }

        self.assertEqual(result_summary(empty, "experiment")["status"], "missing_arms")


if __name__ == "__main__":
    unittest.main()
