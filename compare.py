# /// script
# requires-python = ">=3.11"
# dependencies = ["clickhouse-connect==1.11.0", "psycopg[binary]==3.3.9"]
# ///
"""Compare PostgreSQL and ClickHouse for an existing self-hosted Flagsmith experiment."""

import hmac
import json
import math
import os
import re
import subprocess
import sys
from argparse import ArgumentParser
from collections import Counter
from contextlib import ExitStack
from datetime import UTC, datetime
from pathlib import Path
from secrets import token_bytes
from urllib.error import HTTPError
from urllib.parse import quote, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

import clickhouse_connect
import psycopg
from clickhouse_connect.driver.exceptions import ClickHouseError

FLAGSMITH_VERSION = "2.295.2"
IMAGE = f"docker.flagsmith.com/flagsmith/flagsmith:{FLAGSMITH_VERSION}"
EXPOSURE = "$flag_exposure"
PROVIDERS = ("postgres", "clickhouse")

# Build the actual released SQL in a network-disabled container. It receives
# metric definitions and validated table names, never a token or warehouse DSN.
BUILD_SQL = """
import json
import sys

import django
django.setup()

from experimentation.dataclasses import MetricSpec
from experimentation.results_query import ResultsQueryBuilder
from experimentation.warehouses.dialect import ClickHouseDialect, PostgresDialect

payload = json.load(sys.stdin)
specs = [MetricSpec(**metric) for metric in payload["metrics"]]
queries = {}
for name, table in payload["tables"].items():
    if name == "postgres":
        dialect = PostgresDialect(events_table_name=table)
    else:
        dialect = ClickHouseDialect()
        dialect.events_table_name = table
    queries[name] = ResultsQueryBuilder(specs, dialect).build_query()
print(json.dumps(queries))
"""


class NotReady(RuntimeError):
    """The comparison cannot certify a result."""


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def get_json(base, path, headers, description):
    try:
        with build_opener(NoRedirect()).open(
            Request(base + path, headers=headers, method="GET"), timeout=10
        ) as response:
            return json.load(response)
    except HTTPError as exc:
        raise NotReady(f"Flagsmith {description} returned HTTP {exc.code}") from None
    except (OSError, ValueError) as exc:
        raise NotReady(
            f"Could not read Flagsmith {description} ({type(exc).__name__})"
        ) from None


def utc_timestamp(value):
    timestamp = datetime.fromisoformat(value)
    if timestamp.tzinfo is None:
        raise NotReady(
            "Timestamps require a UTC offset, for example 2026-11-28T20:00:00Z"
        )
    return timestamp.astimezone(UTC)


def experiment_metadata(base, env_key, experiment_id, requested_end):
    base = base.rstrip("/")
    url = urlsplit(base)
    if (
        not url.hostname
        or url.username
        or url.password
        or url.query
        or url.fragment
        or (
            url.scheme != "https"
            and not (
                url.scheme == "http"
                and url.hostname in {"localhost", "127.0.0.1", "::1"}
            )
        )
    ):
        raise NotReady("Use an HTTPS Flagsmith API URL, or HTTP on localhost")

    if token := os.environ.get("FLAGSMITH_TOKEN"):
        authorization = f"Token {token}"
    elif api_key := os.environ.get("FLAGSMITH_ADMIN_API_KEY"):
        authorization = f"Api-Key {api_key}"
    else:
        raise NotReady("Set FLAGSMITH_TOKEN or FLAGSMITH_ADMIN_API_KEY")

    headers = {"Accept": "application/json", "Authorization": authorization}
    version = get_json(base, "/version/", {}, "version")
    if (
        version.get("image_tag") != FLAGSMITH_VERSION
        or version.get("is_saas") is not False
    ):
        raise NotReady(f"Only self-hosted Flagsmith {FLAGSMITH_VERSION} is supported")
    prefix = f"/api/v1/environments/{quote(env_key, safe='')}"
    path = f"{prefix}/experiments/{experiment_id}/"
    experiment = get_json(base, path, headers, "experiment")
    if not experiment["started_at"] or experiment["status"] not in {
        "running",
        "completed",
    }:
        raise NotReady("The experiment must have started")
    start = utc_timestamp(experiment["started_at"])
    now = datetime.now(UTC)
    terminal = utc_timestamp(experiment["ended_at"]) if experiment["ended_at"] else now
    # Include only elapsed whole seconds by default for a running experiment.
    end = requested_end or (
        terminal if experiment["ended_at"] else terminal.replace(microsecond=0)
    )
    if not start < end <= terminal:
        raise NotReady(
            "The end must be after experiment start and at or before its current end"
        )

    metrics = []
    for attached in experiment["metrics"]:
        metric_id = int(attached["metric"])
        metric = get_json(
            base, f"{prefix}/experiment-metrics/{metric_id}/", headers, "metric"
        )
        metrics.append(
            {
                "metric_id": metric_id,
                "name": metric["name"],
                "event": metric["definition"]["event"],
                "aggregation": metric["aggregation"],
                "lower_is_better": metric["direction"] == "down",
            }
        )
    if not metrics:
        raise NotReady("The experiment has no metrics")
    if any(
        metric["aggregation"] not in {"count", "sum", "mean", "occurrence"}
        for metric in metrics
    ):
        raise NotReady("The experiment uses an unsupported metric aggregation")
    known_arms, expected_arms = experiment_arms(experiment)

    def confirm_definition():
        observed = get_json(base, path, headers, "experiment")
        if observed != experiment:
            raise NotReady(
                "The experiment definition changed during the comparison. Retry with a fixed window."
            )
        for metric in metrics:
            current = get_json(
                base,
                f"{prefix}/experiment-metrics/{metric['metric_id']}/",
                headers,
                "metric",
            )
            if (
                current["definition"]["event"] != metric["event"]
                or current["aggregation"] != metric["aggregation"]
                or (current["direction"] == "down") != metric["lower_is_better"]
            ):
                raise NotReady("A metric definition changed during the comparison")

    return (
        experiment,
        metrics,
        known_arms,
        expected_arms,
        start,
        end,
        confirm_definition,
    )


def experiment_arms(experiment):
    options = {
        option["id"]: option["key"]
        for option in experiment["feature"]["multivariate_options"]
    }
    known = {"control", *(key for key in options.values() if key)}
    expected = set()
    # A completed experiment may no longer have a rollout override. Use its
    # observed keyed arms and require at least two analyzed arms in that case.
    if rollout := experiment["experiment_rollout"]:
        allocated = 0
        for variant in rollout["multivariate_feature_state_values"]:
            weight = variant["percentage_allocation"]
            if weight > 0:
                key = options.get(variant["multivariate_feature_option"])
                if not key:
                    raise NotReady(
                        "The rollout includes an allocated variant without a key"
                    )
                expected.add(key)
                allocated += weight
        if allocated < 100:
            expected.add("control")
    return known, expected


def identifier(name):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)?", name):
        raise NotReady(
            "Use an unquoted table name or schema.table with letters, digits, and underscores"
        )
    return ".".join(f'"{part}"' for part in name.split("."))


def generate_queries(metrics, tables):
    payload = {
        "metrics": [
            {key: value for key, value in metric.items() if key != "name"}
            for metric in metrics
        ],
        "tables": tables,
    }
    try:
        process = subprocess.run(
            [
                "docker",
                "run",
                "--rm",
                "--interactive",
                "--network",
                "none",
                "--entrypoint",
                "python",
                "-e",
                "DJANGO_SETTINGS_MODULE=app.settings.production",
                "-e",
                "DATABASE_URL=postgresql://unused:unused@localhost/unused",
                "-e",
                "DJANGO_SECRET_KEY=offline-query-generator",
                IMAGE,
                "-c",
                BUILD_SQL,
            ],
            text=True,
            input=json.dumps(payload),
            capture_output=True,
            timeout=180,
            check=True,
        )
        return json.loads(process.stdout)
    except (OSError, subprocess.SubprocessError, ValueError) as exc:
        raise NotReady(
            f"Could not generate Flagsmith SQL in Docker ({type(exc).__name__})"
        ) from None


def open_query(stack, provider, dsn):
    if provider == "postgres":
        connection = stack.enter_context(
            psycopg.connect(
                dsn,
                connect_timeout=10,
                cursor_factory=psycopg.ClientCursor,
                options="-c default_transaction_read_only=on -c statement_timeout=30000 -c timezone=UTC",
            )
        )
        connection.read_only = True
        connection.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ

        def execute(sql, params):
            with connection.cursor() as cursor:
                cursor.execute(sql, params)
                return cursor.fetchall()
    else:
        connection = clickhouse_connect.get_client(
            dsn=dsn, query_retries=0, connect_timeout=10, send_receive_timeout=30
        )
        stack.callback(connection.close)

        def execute(sql, params):
            return connection.query(
                sql,
                parameters=params,
                settings={"join_use_nulls": 0, "aggregate_functions_null_for_empty": 0},
            ).result_rows

    return execute


def event_query(provider, table):
    if provider == "postgres":
        event_filter = "event = ANY(%(metric_events)s)"
        window = "timestamp >= %(window_start)s AND timestamp < %(window_end)s"
    else:
        event_filter = "event IN %(metric_events)s"
        window = (
            "timestamp >= toDateTime64(%(exact_start)s, 6, 'UTC') "
            "AND timestamp < toDateTime64(%(exact_end)s, 6, 'UTC')"
        )
    exposure_filter = "event = %(exposure_event)s AND feature_name = %(feature_name)s"
    scoped = f"environment_key = %(environment_key)s AND {window}"
    # Limit the evidence scan to this feature's exposures and events of its
    # exposed identities. Keep multiplicity without emitting user identifiers.
    return f"""
        SELECT event, identifier, timestamp, value FROM {table}
        WHERE {scoped} AND (({exposure_filter}) OR (
            {event_filter} AND identifier IN (
                SELECT identifier FROM {table} WHERE {scoped} AND {exposure_filter}
            )
        ))
        LIMIT %(limit)s
    """


def event_evidence(query, sql, params, salt):
    rows = query(sql, params)
    if len(rows) == params["limit"]:
        raise NotReady(
            "Event limit reached. Narrow the window or increase --max-events."
        )
    records = Counter()
    for event, identity, timestamp, value in rows:
        normalized = (
            timestamp.replace(tzinfo=UTC)
            if timestamp.tzinfo is None
            else timestamp.astimezone(UTC)
        )
        row = json.dumps(
            [event, identity, normalized.isoformat(), value], separators=(",", ":")
        )
        records[(event, hmac.digest(salt, row.encode(), "sha256"))] += 1
    return records


def event_differences(postgres, clickhouse):
    by_event = {}
    for field, difference in (
        ("postgres_only", postgres - clickhouse),
        ("clickhouse_only", clickhouse - postgres),
    ):
        for (event, _), count in difference.items():
            row = by_event.setdefault(
                event, {"event": event, "postgres_only": 0, "clickhouse_only": 0}
            )
            row[field] += count
    return [by_event[event] for event in sorted(by_event)]


def next_action(reason, metric_diff, end):
    if reason == "event_data_and_metric_aggregates_match":
        return "Review the matching evidence before approving the migration."
    if reason == "warehouse_event_data_differs":
        action = "Reconcile the listed event types and counts with the backfill. Check missing and duplicate rows."
    elif any(
        isinstance(item[provider], str)
        for item in metric_diff
        for provider in PROVIDERS
    ):
        action = "Inspect the affected arms for invalid numeric samples. Confirm the metric policy before correcting historical events."
    else:
        action = "Inspect the affected arms and metrics for window rounding, attribution, or warehouse conversion differences."
    return f"{action} Rerun with --until {end.isoformat()}."


def warehouse_metrics(rows, metrics):
    by_arm = {}
    for row in rows:
        arm, unit_count, *values = row
        if len(values) != 2 * len(metrics):
            raise NotReady(
                "Flagsmith aggregate columns did not match the metric definitions"
            )
        by_arm[arm] = {
            "n": unit_count,
            "metrics": {
                str(metric["metric_id"]): {
                    "sum": json_number(values[2 * i]),
                    "sum_squares": json_number(values[2 * i + 1]),
                }
                for i, metric in enumerate(metrics)
            },
        }
    return by_arm


def json_number(value):
    return float(value) if value is not None and math.isfinite(value) else str(value)


def metric_differences(postgres, clickhouse):
    differences = []
    for arm in sorted(postgres.keys() | clickhouse.keys()):
        left = postgres.get(arm)
        right = clickhouse.get(arm)
        if left is None or right is None or left["n"] != right["n"]:
            differences.append(
                {
                    "arm": arm,
                    "field": "n",
                    "postgres": left["n"] if left else None,
                    "clickhouse": right["n"] if right else None,
                }
            )
        if left is None or right is None:
            continue
        for metric, values in left["metrics"].items():
            for field, value in values.items():
                candidate = right["metrics"][metric][field]
                finite = isinstance(value, float) and isinstance(candidate, float)
                if not finite or not math.isclose(
                    value, candidate, rel_tol=1e-9, abs_tol=1e-9
                ):
                    differences.append(
                        {
                            "arm": arm,
                            "metric_id": int(metric),
                            "field": field,
                            "postgres": value,
                            "clickhouse": candidate,
                        }
                    )
    return differences


def audit(args):
    end = utc_timestamp(args.until) if args.until else None
    experiment, metrics, known_arms, expected_arms, start, end, confirm = (
        experiment_metadata(args.flagsmith_url, args.environment, args.experiment, end)
    )
    tables = {
        "postgres": identifier(args.postgres_table),
        "clickhouse": identifier(args.clickhouse_table),
    }
    inputs = {
        "postgres": os.environ.get("PARITY_POSTGRES_DSN"),
        "clickhouse": os.environ.get("PARITY_CLICKHOUSE_DSN"),
    }
    if not all(inputs.values()):
        raise NotReady("Set PARITY_POSTGRES_DSN and PARITY_CLICKHOUSE_DSN")
    queries = generate_queries(metrics, tables)
    print(
        f"Checking experiment {args.experiment} ({experiment['status']})",
        file=sys.stderr,
        flush=True,
    )
    params = {
        "environment_key": args.environment,
        "feature_name": experiment["feature"]["name"],
        "exposure_event": EXPOSURE,
        "window_start": start,
        "window_end": end,
        "exact_start": start.strftime("%Y-%m-%d %H:%M:%S.%f"),
        "exact_end": end.strftime("%Y-%m-%d %H:%M:%S.%f"),
        "metric_events": [metric["event"] for metric in metrics],
        "limit": args.max_events + 1,
        **{f"metric_{i}_event": metric["event"] for i, metric in enumerate(metrics)},
    }
    salt = token_bytes(32)
    snapshots, results = {}, {}
    for provider in PROVIDERS:
        try:
            with ExitStack() as stack:
                execute = open_query(stack, provider, inputs[provider])
                sql = event_query(provider, tables[provider])
                snapshots[provider] = event_evidence(execute, sql, params, salt)
                results[provider] = warehouse_metrics(
                    execute(queries[provider], params), metrics
                )
                if provider == "clickhouse" and snapshots[provider] != event_evidence(
                    execute, sql, params, salt
                ):
                    raise NotReady("ClickHouse events changed during the comparison")
        except (psycopg.Error, ClickHouseError, OSError) as exc:
            raise NotReady(
                f"Could not query {provider} ({type(exc).__name__})"
            ) from None
    confirm()
    source, target = (snapshots[provider] for provider in PROVIDERS)
    pg_stats, ch_stats = (results[provider] for provider in PROVIDERS)
    metric_diff = metric_differences(pg_stats, ch_stats)
    if not source and not target:
        raise NotReady("Neither warehouse has matching events in this window")
    if source != target:
        verdict, reason = "HOLD", "warehouse_event_data_differs"
    elif metric_diff:
        agrees_on_invalid = all(
            item["postgres"] == item["clickhouse"] for item in metric_diff
        )
        reason = (
            "non_finite_metric_aggregate"
            if agrees_on_invalid
            else "warehouse_metric_calculation_differs"
        )
        verdict = "HOLD"
    elif len(pg_stats) < 2 or not expected_arms <= pg_stats.keys():
        raise NotReady(
            "The window has no analyzed exposures for at least one expected arm"
        )
    elif pg_stats.keys() - known_arms:
        raise NotReady("The window has an exposure for an unrecognized arm")
    else:
        verdict, reason = "PASS", "event_data_and_metric_aggregates_match"
    metric_names = {metric["metric_id"]: metric["name"] for metric in metrics}
    for difference in metric_diff:
        if "metric_id" in difference:
            difference["metric"] = metric_names[difference["metric_id"]]
    return {
        "verdict": verdict,
        "reason": reason,
        "next_action": next_action(reason, metric_diff, end),
        "flagsmith_version": FLAGSMITH_VERSION,
        "experiment": {
            "id": experiment["id"],
            "name": experiment["name"],
            "status": experiment["status"],
        },
        "window": {
            "start_inclusive": start.isoformat(),
            "end_exclusive": end.isoformat(),
        },
        "metrics": metrics,
        "warehouses": {
            provider: {"events": snapshots[provider].total(), "arms": results[provider]}
            for provider in PROVIDERS
        },
        "event_difference": {
            "postgres_only": (source - target).total(),
            "clickhouse_only": (target - source).total(),
        },
        "event_differences_by_type": event_differences(source, target),
        "metric_differences": metric_diff,
    }


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--flagsmith-url", required=True)
    parser.add_argument(
        "--environment", required=True, help="Existing Flagsmith environment SDK key"
    )
    parser.add_argument(
        "--experiment", required=True, type=int, help="Existing Flagsmith experiment ID"
    )
    parser.add_argument("--until", help="Exclusive ISO 8601 cutoff for the comparison")
    parser.add_argument("--postgres-table", default="flagsmith_exp.events")
    parser.add_argument("--clickhouse-table", default="flagsmith_exp.events")
    parser.add_argument("--max-events", default=100_000, type=int)
    parser.add_argument(
        "--report", type=Path, help="Create a new JSON report at this path"
    )
    args = parser.parse_args()
    if args.experiment < 1 or args.max_events < 1:
        parser.error("--experiment and --max-events must be positive")
    try:
        report = audit(args)
        status = 0 if report["verdict"] == "PASS" else 1
    except NotReady as exc:
        report, status = {"verdict": "INCONCLUSIVE", "reason": str(exc)}, 2
    except (KeyError, TypeError, ValueError) as exc:
        report, status = (
            {
                "verdict": "INCONCLUSIVE",
                "reason": f"Unexpected metadata or input ({type(exc).__name__})",
            },
            2,
        )
    output = json.dumps(report, allow_nan=False, indent=2) + "\n"
    try:
        if args.report:
            descriptor = os.open(
                args.report, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600
            )
            with os.fdopen(descriptor, "w", encoding="utf-8") as report_file:
                report_file.write(output)
    except OSError as exc:
        print(
            f"Could not create the requested report ({type(exc).__name__})",
            file=sys.stderr,
        )
        status = 2
    print(output, end="")
    return status


if __name__ == "__main__":
    sys.exit(main())
