import unittest
from datetime import UTC, datetime

from compare import (
    NoRedirect,
    NotReady,
    event_differences,
    event_evidence,
    experiment_arms,
    identifier,
    metric_differences,
    next_action,
    utc_timestamp,
    warehouse_metrics,
)


class MigrationReviewTests(unittest.TestCase):
    def test_unallocated_variant_is_known_without_requiring_exposures(self):
        data = {
            "feature": {
                "multivariate_options": [
                    {"id": 1, "key": "treatment"},
                    {"id": 2, "key": "unused"},
                ]
            },
            "experiment_rollout": {
                "multivariate_feature_state_values": [
                    {"multivariate_feature_option": 1, "percentage_allocation": 50},
                    {"multivariate_feature_option": 2, "percentage_allocation": 0},
                ],
            },
        }
        self.assertEqual(
            experiment_arms(data),
            ({"control", "treatment", "unused"}, {"control", "treatment"}),
        )

    def test_metric_difference_reports_non_finite_values_as_strings(self):
        specs = [{"metric_id": 9}]
        left = warehouse_metrics([("treatment", 1, 30, 900)], specs)
        right = warehouse_metrics([("treatment", 1, float("nan"), float("nan"))], specs)
        self.assertEqual(
            metric_differences(left, right)[0],
            {
                "arm": "treatment",
                "metric_id": 9,
                "field": "sum",
                "postgres": 30.0,
                "clickhouse": "nan",
            },
        )
        self.assertEqual(metric_differences(left, left), [])
        self.assertTrue(metric_differences(right, right))

    def test_metric_difference_ignores_float_roundoff_within_tolerance(self):
        specs = [{"metric_id": 9}]
        postgres = warehouse_metrics([("treatment", 1, 0.1 + 0.2, 9)], specs)
        clickhouse = warehouse_metrics([("treatment", 1, 0.3, 9)], specs)
        self.assertEqual(metric_differences(postgres, clickhouse), [])

    def test_event_counts_preserve_duplicates_and_normalize_utc(self):
        value = utc_timestamp("2026-11-28T20:00:00Z")
        one = ("event", "test-identity", value, "60")
        two = ("event", "test-identity", value.replace(tzinfo=None), "60")

        def scan(rows):
            return event_evidence(lambda *_: rows, "", {"limit": 3}, b"test-salt")

        self.assertEqual(scan([one]), scan([two]))
        self.assertNotEqual(scan([one]), scan([one, two]))
        with self.assertRaisesRegex(NotReady, "Event limit reached"):
            scan([one, two, one])
        self.assertEqual(
            event_differences(scan([one, two]), scan([one])),
            [{"event": "event", "postgres_only": 1, "clickhouse_only": 0}],
        )

    def test_hold_includes_the_same_cutoff_for_the_recheck(self):
        end = utc_timestamp("2026-11-28T20:00:00Z")
        action = next_action("warehouse_event_data_differs", [], end)
        self.assertIn("backfill", action)
        self.assertIn("--until 2026-11-28T20:00:00+00:00", action)

    def test_table_name_is_quoted_and_arbitrary_sql_rejected(self):
        self.assertEqual(identifier("flagsmith_exp.events"), '"flagsmith_exp"."events"')
        with self.assertRaises(NotReady):
            identifier("public.events; SELECT 1")

    def test_timestamps_require_time_zone(self):
        self.assertEqual(
            utc_timestamp("2026-11-28T12:00:00-08:00"),
            datetime(2026, 11, 28, 20, tzinfo=UTC),
        )
        with self.assertRaises(NotReady):
            utc_timestamp("2026-11-28T12:00:00")

    def test_metadata_requests_do_not_forward_tokens_on_redirect(self):
        self.assertIsNone(
            NoRedirect().redirect_request(
                None, None, 302, "", {}, "https://example.com/"
            )
        )


if __name__ == "__main__":
    unittest.main()
