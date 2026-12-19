# /// script
# requires-python = ">=3.11"
# dependencies = ["flagsmith==6.6.0", "openai>=2,<3"]
# ///
"""Exercise the migration command against an existing, running staging experiment."""

import json
import os
import subprocess
import sys
import time
from argparse import ArgumentParser
from datetime import UTC, datetime
from pathlib import Path
from secrets import token_urlsafe
from tempfile import TemporaryDirectory
from uuid import uuid4

from flagsmith import EventProcessorConfig, Flagsmith

from gmi_workload import CORRECT, DEFAULT_MODELS, LATENCY, GmiUnavailable, benchmark
from replay import EVENT, ROOT, Lab, create_admin, create_experiments, initialise, until

SOURCE_TABLE = "experimentation_sdkexperimentationevent"
FEATURE = "staging_checkout_v2"
CONVERSION = "checkout_completed"
OVERLAY = """
services:
  postgres:
    ports:
      - '127.0.0.1::5432'
  clickhouse:
    ports:
      - '127.0.0.1::8123'
"""


def run_check(cmd, env, expected, label, verbose):
    result = subprocess.run(cmd, env=env, text=True, capture_output=True, check=False)
    if verbose:
        print(result.stdout, end="", flush=True)
    report = json.loads(result.stdout)
    if (result.returncode, report["reason"]) != expected:
        raise AssertionError(
            f"{label}: unexpected result {result.returncode}: {report['reason']}"
        )
    print(f"{report['verdict']:12} {label} ({report['reason']})", flush=True)
    return report


def stage_and_check(lab, verbose, gmi_key=None):
    api = lab.endpoint("flagsmith", 8000, "/health/liveness/")
    ingest = lab.endpoint("ingestion", 8080, "/health")
    token = create_admin(api)
    admin, project, warehouses = initialise(api, ingest, token=token)
    env_key, events_url = warehouses["PostgreSQL"]
    if gmi_key:
        feature = "gmi_model_benchmark"
        definitions = [
            ("GMI exact-answer success", CORRECT, "occurrence", "up"),
            ("GMI response latency", LATENCY, "mean", "down"),
        ]
        hypothesis = "The treatment model improves exact-answer success; latency is measured alongside it."
    else:
        feature = FEATURE
        definitions = [
            ("Checkout latency", EVENT, "mean", "down"),
            ("Checkout completion", CONVERSION, "occurrence", "up"),
        ]
        hypothesis = "The treatment reduces mean checkout latency."
    experiment_path = create_experiments(
        admin,
        project,
        {"PostgreSQL": warehouses["PostgreSQL"]},
        feature,
        experiment_metrics=definitions,
        hypothesis=hypothesis,
    )["PostgreSQL"]
    experiment_id = int(experiment_path.rsplit("/", 1)[1])
    metadata_before = admin(experiment_path + "/")
    metric_ids = {
        metric["aggregation"]: str(metric["metric"])
        for metric in metadata_before["metrics"]
    }
    latency_id, success_id = metric_ids["mean"], metric_ids["occurrence"]
    results_before = admin(experiment_path + "/results/")
    warehouse_before = admin(f"/api/v1/environments/{env_key}/warehouse-connections/")

    client = Flagsmith(
        environment_key=env_key,
        api_url=api + "/api/v1/",
        enable_events=True,
        event_processor_config=EventProcessorConfig(events_api_url=events_url),
    )
    chosen = {}
    workload = None
    try:
        if gmi_key:
            print(
                "Running six public benchmark cases per model on GMI Cloud", flush=True
            )
            workload = benchmark(client, feature, gmi_key, DEFAULT_MODELS)
        else:
            for number in range(60):
                identity = f"staging-{number}"
                flag = client.get_identity_flags(identity).get_flag(feature)
                if flag.experiment and flag.experiment.in_experiment:
                    chosen.setdefault(flag.variant, identity)
                if len(chosen) == 2:
                    break
            assert chosen.keys() == {"control", "treatment"}
            for identity in chosen.values():
                client.get_experiment_flag(feature, identifier=identity)
            time.sleep(0.03)
            for arm, value in {"control": 80, "treatment": 60}.items():
                client.track_event(EVENT, identifier=chosen[arm], value=value)
            for _ in range(2):
                client.track_event(CONVERSION, identifier=chosen["treatment"], value=1)
            client.flush_events()
    finally:
        client.close()

    expected_rows = 6
    if workload:
        expected_rows = sum(
            2 * arm["requests"] + arm["correct"] for arm in workload["arms"].values()
        )
    pg = (
        "postgres",
        "psql",
        "-U",
        "postgres",
        "-d",
        "flagsmith",
        "-v",
        "ON_ERROR_STOP=1",
    )
    ch = (
        "clickhouse",
        "clickhouse-client",
        "--user",
        "parity",
        "--password",
        "local-parity",
    )
    scope = f"environment_key = '{env_key}'"
    columns = "environment_key,event,feature_name,timestamp,identifier,value"
    reader_password = token_urlsafe(24)
    lab.compose(
        "exec",
        "-T",
        *pg,
        "-c",
        f"CREATE ROLE parity_read LOGIN PASSWORD '{reader_password}'; "
        f"GRANT SELECT ON public.{SOURCE_TABLE} TO parity_read;",
        capture=True,
    )
    lab.compose(
        "exec",
        "-T",
        *ch,
        "--multiquery",
        input=f"CREATE USER parity_read IDENTIFIED BY '{reader_password}' SETTINGS readonly=2; "
        "GRANT SELECT ON flagsmith_exp.events TO parity_read;",
        capture=True,
    )
    pg_addr = lab.compose("port", "postgres", "5432", capture=True).strip()
    ch_addr = lab.compose("port", "clickhouse", "8123", capture=True).strip()
    env = {
        **{key: value for key, value in os.environ.items() if key != "GMI_API_KEY"},
        "FLAGSMITH_TOKEN": token,
        "PARITY_POSTGRES_DSN": f"postgresql://parity_read:{reader_password}@{pg_addr}/flagsmith",
        "PARITY_CLICKHOUSE_DSN": f"http://parity_read:{reader_password}@{ch_addr}/flagsmith_exp",
    }

    def copy_source():
        rows = lab.compose(
            "exec",
            "-T",
            *pg,
            "-Atc",
            f"SELECT row_to_json(row) FROM (SELECT {columns} FROM {SOURCE_TABLE} WHERE {scope}) row;",
            capture=True,
        )
        normalized = []
        for line in rows.splitlines():
            row = json.loads(line)
            row["timestamp"] = (
                datetime.fromisoformat(row["timestamp"])
                .astimezone(UTC)
                .strftime("%Y-%m-%d %H:%M:%S.%f")[:23]
            )
            row["feature_name"] = row["feature_name"] or ""
            row["collected_at"] = row["timestamp"]
            normalized.append(row)
        return normalized if len(normalized) == expected_rows else None

    rows = until("SDK events to reach source PostgreSQL", copy_source)

    def copy_to_target(records):
        lab.compose(
            "exec",
            "-T",
            *ch,
            "--query",
            f"INSERT INTO flagsmith_exp.events ({columns},collected_at) FORMAT JSONEachRow",
            input="\n".join(json.dumps(record) for record in records) + "\n",
        )

    time.sleep(1.05)
    cutoff = datetime.now(UTC).replace(microsecond=0).isoformat()
    cmd = [
        "uv",
        "run",
        "--script",
        str(ROOT / "compare.py"),
        "--flagsmith-url",
        api,
        "--environment",
        env_key,
        "--experiment",
        str(experiment_id),
        "--until",
        cutoff,
        "--postgres-table",
        f"public.{SOURCE_TABLE}",
    ]
    public_cmd = (
        "uv run --script compare.py --flagsmith-url <staging-api> "
        f"--environment <sdk-key> --experiment {experiment_id} --until <cutoff>"
    )
    print(
        f"Existing Flagsmith experiment #{experiment_id}  |  {metadata_before['status']}",
        flush=True,
    )
    print(public_cmd, flush=True)
    latency_event = LATENCY if workload else EVENT
    treatment_latency = next(
        row
        for row in rows
        if row["event"] == latency_event and (workload or row["value"] == "60")
    )
    copy_to_target(row for row in rows if row is not treatment_latency)
    missing = run_check(
        cmd,
        env,
        (1, "warehouse_event_data_differs"),
        "Target missing an event",
        verbose,
    )
    assert missing["event_difference"] == {"postgres_only": 1, "clickhouse_only": 0}
    assert missing["event_differences_by_type"] == [
        {"event": latency_event, "postgres_only": 1, "clickhouse_only": 0}
    ]
    assert f"--until {cutoff}" in missing["next_action"]
    print(f"  Backfill {latency_event}: 1 row missing from ClickHouse.", flush=True)
    copy_to_target([treatment_latency])
    clean = run_check(
        cmd,
        env,
        (0, "event_data_and_metric_aggregates_match"),
        "Target backfill complete",
        verbose,
    )
    assert all(
        warehouse["events"] == expected_rows
        for warehouse in clean["warehouses"].values()
    )
    # The comparison already checked aggregates with floating-point tolerance.
    assert clean["metric_differences"] == []
    postgres_arms = clean["warehouses"]["postgres"]["arms"]
    if workload:
        for arm, observed in workload["arms"].items():
            result = postgres_arms[arm]
            assert result["n"] == observed["requests"]
            assert result["metrics"][success_id]["sum"] == observed["correct"]
            assert (
                abs(
                    result["metrics"][latency_id]["sum"] / result["n"]
                    - observed["mean_latency_ms"]
                )
                < 1e-6
            )
            print(
                f"  {arm}: {observed['model']} | {observed['correct']}/{observed['requests']} correct | {observed['mean_latency_ms']:.1f} ms mean",
                flush=True,
            )
        assert admin(experiment_path + "/") == metadata_before
        assert admin(experiment_path + "/results/") == results_before
        # The diagnostic is read-only. Refresh separately on this disposable
        # experiment to check the real Flagsmith results API against its queries.
        admin(experiment_path + "/results/refresh/", method="POST")

        def source_results():
            result = admin(experiment_path + "/results/")["results"]
            if result and result["last_error_at"]:
                raise RuntimeError(
                    "Flagsmith could not calculate staging experiment results"
                )
            return result and result["payload"]

        payload = until("Flagsmith to compute staging results", source_results)
        for metric_result in payload["metrics"]:
            for arm, values in metric_result["variants"].items():
                assert values["n"] == postgres_arms[arm]["n"]
                expected_sum = postgres_arms[arm]["metrics"][
                    str(metric_result["metric_id"])
                ]["sum"]
                assert abs(values["sum"] - expected_sum) < 1e-6
        assert {str(metric["metric_id"]) for metric in payload["metrics"]} == {
            success_id,
            latency_id,
        }
        assert all(
            set(metric["variants"]) == set(workload["arms"])
            for metric in payload["metrics"]
        )
        print(
            "Verified GMI benchmark aggregates against the Flagsmith results API.",
            flush=True,
        )
        return {
            "gmi_benchmark": workload,
            "missing_event": missing,
            "recovered": clean,
            "flagsmith_results": payload["metrics"],
        }
    assert postgres_arms["treatment"]["metrics"][success_id]["sum"] == 1

    malformed = {**treatment_latency, "value": "NaN"}
    # Preserve event order and keep the same frozen cutoff for both warehouses.
    inserted = lab.compose(
        "exec",
        "-T",
        *pg,
        "-Atc",
        f"""INSERT INTO {SOURCE_TABLE} ({columns})
            SELECT environment_key,event,feature_name,timestamp,identifier,'NaN'
            FROM {SOURCE_TABLE}
            WHERE {scope} AND event='{EVENT}' AND value='60' RETURNING id;""",
        capture=True,
    )
    assert "INSERT 0 1" in inserted
    copy_to_target([malformed])
    bad = run_check(
        cmd,
        env,
        (1, "warehouse_metric_calculation_differs"),
        "Same data, different metric calculation",
        verbose,
    )
    assert bad["event_difference"] == {"postgres_only": 0, "clickhouse_only": 0}
    pg_treatment = bad["warehouses"]["postgres"]["arms"]["treatment"]["metrics"]
    ch_treatment = bad["warehouses"]["clickhouse"]["arms"]["treatment"]["metrics"]
    assert pg_treatment[latency_id]["sum"] == 30
    assert ch_treatment[latency_id]["sum"] == "nan"
    assert {change["field"] for change in bad["metric_differences"]} == {
        "sum",
        "sum_squares",
    }
    print("  PostgreSQL: 30 ms  |  ClickHouse: non-finite result", flush=True)
    assert all(
        change["metric"] == "Checkout latency" for change in bad["metric_differences"]
    )
    assert "invalid numeric samples" in bad["next_action"]

    limited = run_check(
        [*cmd, "--max-events", "1"],
        env,
        (2, "Event limit reached. Narrow the window or increase --max-events."),
        "Truncated scan cannot pass",
        verbose,
    )
    # Repair only the intentional fixture rows in the disposable lab. The
    # comparison tool uses the same read-only connections and cutoff throughout.
    lab.compose(
        "exec",
        "-T",
        *pg,
        "-c",
        f"DELETE FROM {SOURCE_TABLE} WHERE {scope} AND event='{EVENT}' AND value='NaN';",
    )
    lab.compose(
        "exec",
        "-T",
        *ch,
        "--query",
        (
            f"ALTER TABLE flagsmith_exp.events DELETE WHERE {scope} "
            f"AND event='{EVENT}' AND value='NaN' SETTINGS mutations_sync=1"
        ),
    )
    repaired = run_check(
        cmd,
        env,
        (0, "event_data_and_metric_aggregates_match"),
        "Invalid staging sample corrected",
        verbose,
    )
    assert repaired["warehouses"] == clean["warehouses"]
    assert admin(experiment_path + "/") == metadata_before
    assert admin(experiment_path + "/results/") == results_before
    warehouse_after = admin(f"/api/v1/environments/{env_key}/warehouse-connections/")
    connection_before = (
        warehouse_before[0]
        if isinstance(warehouse_before, list)
        else warehouse_before["results"][0]
    )
    connection_after = (
        warehouse_after[0]
        if isinstance(warehouse_after, list)
        else warehouse_after["results"][0]
    )
    assert connection_before["id"] == connection_after["id"]
    assert connection_before["config"] == connection_after["config"]
    print(
        "Verified: experiment definition, warehouse configuration, and published results left untouched.",
        flush=True,
    )
    return {
        "missing_event": missing,
        "recovered": clean,
        "invalid_metric": bad,
        "event_limit": limited,
        "repaired_metric": repaired,
    }


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--evidence", type=Path)
    parser.add_argument(
        "--gmi",
        action="store_true",
        help="Use live GMI Cloud inference for the workload",
    )
    parser.add_argument(
        "--verbose", action="store_true", help="Print full comparison JSON"
    )
    args = parser.parse_args()
    gmi_key = os.environ.get("GMI_API_KEY") if args.gmi else None
    if args.gmi and not gmi_key:
        parser.error("Set GMI_API_KEY for the live GMI benchmark")
    lab = Lab(f"warehouse-migration-{uuid4().hex[:8]}")
    with TemporaryDirectory(prefix="warehouse-migration-") as tmp:
        override = Path(tmp) / "ports.yaml"
        override.write_text(OVERLAY)
        lab.prefix.extend(["--file", str(override)])
        try:
            print("Starting isolated staging services", flush=True)
            lab.compose(
                "--progress", "quiet", "up", "-d", "--wait", "--wait-timeout", "180"
            )
            try:
                evidence = stage_and_check(lab, args.verbose, gmi_key)
            except GmiUnavailable as exc:
                print(f"INCONCLUSIVE: {exc}", file=sys.stderr)
                return 2
            if args.evidence:
                with args.evidence.open("x", encoding="utf-8") as output:
                    json.dump(evidence, output, indent=2, allow_nan=False)
                    output.write("\n")
        finally:
            lab.compose("--progress", "quiet", "down", "--volumes")
    return 0


if __name__ == "__main__":
    sys.exit(main())
