# /// script
# requires-python = ">=3.11"
# dependencies = ["flagsmith==6.6.0"]
# ///
"""Replay SDK events through two real Flagsmith warehouse paths."""

import json
import math
import re
import subprocess
import sys
import time
from argparse import ArgumentParser
from collections import Counter
from contextlib import ExitStack
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from secrets import token_urlsafe
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import uuid4

from flagsmith import EventProcessorConfig, Flagsmith

ROOT = Path(__file__).resolve().parent
VARIANTS = ("control", "treatment")
EVENT = "checkout_latency_ms"


class RequestError(RuntimeError):
    def __init__(self, path, status, body):
        self.status = status
        super().__init__(f"{path}: HTTP {status}: {body[:400]}")


def request(base, path, *, token=None, body=None, method=None):
    request_headers = {"Accept": "application/json"}
    data = None
    if token is not None:
        request_headers["Authorization"] = "Token " + token
    if body is not None:
        data = json.dumps(body, allow_nan=False).encode()
        request_headers["Content-Type"] = "application/json"
    req = Request(base + path, data=data, method=method, headers=request_headers)
    try:
        with urlopen(req, timeout=8) as response:
            raw = response.read()
    except HTTPError as exc:
        details = exc.read().decode(errors="replace") if "/auth/" not in path else ""
        raise RequestError(path.rsplit("/", 2)[-2], exc.code, details) from None
    try:
        return json.loads(raw) if raw else None
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"Invalid JSON from {path.rsplit('/', 2)[-2]}") from exc


def until(description, check, timeout=90):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        result = check()
        if result:
            return result
        time.sleep(0.5)
    raise RuntimeError(f"Timed out waiting for {description}")


def load_fixtures(path):
    cases = json.loads(path.read_text())
    if not isinstance(cases, list) or not cases:
        raise ValueError("Provide a non-empty list of fixture cases")
    names = set()
    for case in cases:
        if not isinstance(case, dict):
            raise TypeError("Each fixture must be an object")
        name = case["name"]
        if (
            not isinstance(name, str)
            or not re.fullmatch(r"[a-z][a-z0-9_]{0,30}", name)
            or name in names
        ):
            raise ValueError(
                "Fixture names must be unique, lowercase and at most 31 characters"
            )
        names.add(name)
        observations = case["observations"]
        before_exposure = case.get("before_exposure", {})
        if not isinstance(observations, dict) or set(observations) != set(VARIANTS):
            raise ValueError(f"{name}: observations must name control and treatment")
        if not isinstance(before_exposure, dict) or set(before_exposure) - set(
            VARIANTS
        ):
            raise ValueError(f"{name}: before_exposure may name control or treatment")
        for values in (*observations.values(), *before_exposure.values()):
            if not isinstance(values, list) or any(
                not is_sample(value) for value in values
            ):
                raise ValueError(
                    f"{name}: provide lists of numeric samples or the string NaN"
                )
        expected = case.get("expected_means_ms")
        if expected is not None and (
            not isinstance(expected, dict)
            or set(expected) != set(VARIANTS)
            or any(
                type(value) not in (int, float) or not math.isfinite(value)
                for value in expected.values()
            )
        ):
            raise ValueError(
                f"{name}: expected means must be finite numbers for both arms"
            )
    return cases


def is_sample(value):
    return value == "NaN" or (type(value) in (int, float) and math.isfinite(value))


class Lab:
    def __init__(self, name):
        self.prefix = [
            "docker",
            "compose",
            "--project-name",
            name,
            "--file",
            str(ROOT / "compose.yaml"),
        ]

    def compose(self, *args, capture=False, **kwargs):
        return subprocess.run(
            self.prefix + list(args),
            check=True,
            text=True,
            capture_output=capture,
            **kwargs,
        ).stdout

    def endpoint(self, service, port, health_path):
        host = self.compose("port", service, str(port), capture=True).strip()
        base = f"http://{host}"

        def ready():
            try:
                with urlopen(base + health_path, timeout=2) as response:
                    return response.status == 200
            except (URLError, TimeoutError):
                return False

        until(f"{service} health", ready)
        return base

    def stored_events(self, provider, environment, feature):
        if not re.fullmatch(r"[a-zA-Z0-9_-]+", environment):
            raise RuntimeError("Unexpected Flagsmith environment key format")
        if provider == "PostgreSQL":
            table = "experimentation_sdkexperimentationevent"
            command = (
                "postgres",
                "psql",
                "-U",
                "postgres",
                "-d",
                "flagsmith",
                "-At",
                "-F",
                "|",
                "-c",
            )
        else:
            table = "flagsmith_exp.events"
            command = (
                "clickhouse",
                "clickhouse-client",
                "--user",
                "parity",
                "--password",
                "local-parity",
                "--query",
            )
        sql = (
            f"SELECT event, identifier, value FROM {table} WHERE environment_key = '{environment}' "
            f"AND (feature_name = '{feature}' OR identifier LIKE '{feature}-%') "
            f"AND (event = '$flag_exposure' OR event = '{EVENT}')"
        )
        if provider == "ClickHouse":
            sql += " FORMAT TabSeparated"
        delimiter = "|" if provider == "PostgreSQL" else "\t"
        raw = self.compose("exec", "-T", *command, sql, capture=True)
        return Counter(tuple(line.split(delimiter)) for line in raw.splitlines())

    def refresh_failure(self, experiment_id):
        # Correlate a failed background refresh to this exact experiment. Keep
        # the raw task traceback out of the report.
        sql = f"""
            SELECT CASE WHEN r.error_details LIKE '%Token "NaN" is invalid.%'
                THEN 'invalid_nan_json' ELSE 'refresh_task_failed' END
            FROM task_processor_task t
            JOIN task_processor_taskrun r ON r.task_id = t.id
            WHERE t.task_identifier = 'tasks.compute_experiment_results'
              AND t.serialized_kwargs::jsonb ->> 'experiment_id' = '{experiment_id:d}'
              AND t.num_failures >= 3 AND NOT t.completed AND r.result = 'FAILURE'
            ORDER BY t.id DESC, r.id DESC LIMIT 1
        """
        reason = self.compose(
            "exec",
            "-T",
            "postgres",
            "psql",
            "-U",
            "postgres",
            "-d",
            "flagsmith",
            "-Atc",
            sql,
            capture=True,
        ).strip()
        return {"status": reason, "api_payload": None} if reason else None


def create_admin(base):
    password = token_urlsafe(24)
    params = {
        "email": "parity@example.invalid",
        "password": password,
        "re_password": password,
        "first_name": "Parity",
        "last_name": "Lab",
        "superuser": True,
    }
    return request(base, "/api/v1/auth/users/", body=params)["key"]


def initialise(base, events_url, token=None):
    token = token or create_admin(base)

    def admin(path, body=None, method=None):
        return request(base, path, token=token, body=body, method=method)

    org = admin("/api/v1/organisations/", {"name": "Warehouse Parity"})["id"]
    project = admin(
        "/api/v1/projects/", {"name": "Warehouse Parity", "organisation": org}
    )["id"]
    clickhouse = {
        "warehouse_type": "clickhouse",
        "config": {
            "host": "clickhouse",
            "port": 8123,
            "database": "flagsmith_exp",
            "username": "parity",
            "secure": False,
        },
        "credentials": {"password": "local-parity"},
    }
    setups = (
        (
            "PostgreSQL",
            {"warehouse_type": "postgres", "config": {"source": "flagsmith_database"}},
            base + "/api/",
        ),
        ("ClickHouse", clickhouse, events_url + "/"),
    )
    warehouses = {}
    for name, config, url in setups:
        env = admin("/api/v1/environments/", {"name": name, "project": project})[
            "api_key"
        ]
        connection = admin(f"/api/v1/environments/{env}/warehouse-connections/", config)
        if name == "PostgreSQL" and connection["status"] != "connected":
            raise RuntimeError(f"{name} warehouse status is {connection['status']}")
        if name == "ClickHouse" and connection["status"] == "errored":
            raise RuntimeError(
                f"{name} warehouse setup failed: {connection['status_detail']}"
            )
        warehouses[name] = (env, url)
    return admin, project, warehouses


def create_experiments(
    admin,
    project,
    warehouses,
    feature_name,
    *,
    experiment_metrics=None,
    hypothesis="The treatment reduces mean checkout latency.",
):
    if experiment_metrics is None:
        experiment_metrics = [
            (f"Checkout latency: {feature_name}", EVENT, "mean", "down")
        ]
    feature = admin(
        f"/api/v1/projects/{project}/features/",
        {
            "name": feature_name,
            "initial_value": "control",
            "default_enabled": True,
        },
    )["id"]
    variant = admin(
        f"/api/v1/projects/{project}/features/{feature}/mv-options/",
        {
            "feature": feature,
            "type": "unicode",
            "string_value": "treatment",
            "key": "treatment",
            "default_percentage_allocation": 0,
        },
    )["id"]
    experiments = {}
    for provider, (env, _) in warehouses.items():
        path = f"/api/v1/environments/{env}"
        metrics = []
        for name, event, aggregation, direction in experiment_metrics:
            metric = admin(
                f"{path}/experiment-metrics/",
                {
                    "name": name,
                    "aggregation": aggregation,
                    "direction": direction,
                    "definition": {"version": 1, "event": event},
                },
            )["id"]
            metrics.append(
                {
                    "metric": metric,
                    "expected_direction": "decrease"
                    if direction == "down"
                    else "increase",
                }
            )
        # Metrics are scoped to environments. Each case gets a fresh feature.
        experiment = admin(
            f"{path}/experiments/",
            {
                "feature": feature,
                "name": feature_name,
                "hypothesis": hypothesis,
                "metrics": metrics,
                "experiment_rollout": {
                    "enabled": True,
                    "rollout_percentage": 100,
                    "feature_state_value": {"type": "string", "value": "control"},
                    "multivariate_feature_state_values": [
                        {
                            "multivariate_feature_option": variant,
                            "percentage_allocation": 50,
                        },
                    ],
                },
            },
        )["id"]
        experiment_path = f"{path}/experiments/{experiment}"
        if admin(f"{experiment_path}/start/", method="POST")["status"] != "running":
            raise RuntimeError("The experiment did not start")
        experiments[provider] = experiment_path
    return experiments


def matched_identities(clients, feature):
    chosen = {}
    for number in range(100):
        identity = f"{feature}-{number}"
        assigned = [
            client.get_identity_flags(identity).get_flag(feature) for client in clients
        ]
        if all(flag.experiment and flag.experiment.in_experiment for flag in assigned):
            left, right = (flag.value for flag in assigned)
            if left == right and left in VARIANTS:
                chosen.setdefault(left, identity)
                if len(chosen) == len(VARIANTS):
                    return chosen
    raise RuntimeError("Could not verify matching control and treatment identities")


def replay_case(lab, base, admin, project, warehouses, case):
    feature = f"parity_{case['name']}"
    experiments = create_experiments(admin, project, warehouses, feature)

    with ExitStack() as stack:
        clients = [
            Flagsmith(
                environment_key=env,
                api_url=base + "/api/v1/",
                enable_events=True,
                event_processor_config=EventProcessorConfig(events_api_url=url),
            )
            for env, url in warehouses.values()
        ]
        for client in clients:
            stack.callback(client.close)
        identities = matched_identities(clients, feature)
        expected_events = Counter()
        for variant, identity in identities.items():
            for value in case.get("before_exposure", {}).get(variant, []):
                for client in clients:
                    client.track_event(EVENT, identifier=identity, value=value)
                expected_events[(EVENT, identity, str(value))] += 1
        time.sleep(0.025)
        for variant, identity in identities.items():
            for client in clients:
                flag = client.get_experiment_flag(feature, identifier=identity)
                if not flag.experiment.in_experiment or flag.variant != variant:
                    raise RuntimeError(
                        "SDK exposure differed from the verified assignment"
                    )
            expected_events[("$flag_exposure", identity, variant)] += 1
        time.sleep(0.025)
        for variant, values in case["observations"].items():
            for value in values:
                for client in clients:
                    client.track_event(
                        EVENT, identifier=identities[variant], value=value
                    )
                expected_events[(EVENT, identities[variant], str(value))] += 1
        for client in clients:
            client.flush_events()

    observed = {}
    for provider, (env, _) in warehouses.items():

        def delivered(provider=provider, env=env):
            rows = lab.stored_events(provider, env, feature)
            return rows if rows == expected_events else None

        rows = until(
            f"{provider} to store all {sum(expected_events.values())} expected SDK events",
            delivered,
        )
        observed[provider] = {
            "event_count": sum(rows.values()),
            "event_fingerprint": sha256(
                json.dumps(sorted(rows.items())).encode()
            ).hexdigest(),
            "result": None,
        }

    # ClickHouse's driver binds a query's datetime cutoff at whole-second
    # precision. A refresh in the last SDK event's second can miss that event.
    time.sleep(1.05)
    for path in experiments.values():
        admin(f"{path}/results/refresh/", method="POST")
    for provider, path in experiments.items():
        experiment_id = int(path.rsplit("/", 1)[1])
        observed[provider]["result"] = until(
            f"{provider} results API",
            lambda path=path, experiment_id=experiment_id: (
                result_summary(admin, path) or lab.refresh_failure(experiment_id)
            ),
        )
    return {
        "case": case["name"],
        "expected_means_ms": case.get("expected_means_ms"),
        "warehouses": observed,
    }


def result_summary(admin, experiment_path):
    try:
        result = admin(f"{experiment_path}/results/")["results"]
    except RequestError as exc:
        if exc.status >= 500:
            return {"status": "http_error", "http_status": exc.status}
        raise
    if not result:
        return None
    if result["last_error_at"]:
        return {"status": "calculation_error", "as_of": result["last_error_at"]}
    if result["payload"] is None:
        return None
    if result["refresh_requested_at"] and datetime.fromisoformat(
        result["as_of"]
    ) < datetime.fromisoformat(result["refresh_requested_at"]):
        return None
    stats = result["payload"]["metrics"][0]["variants"]
    if any(variant not in stats or stats[variant]["n"] == 0 for variant in VARIANTS):
        return {
            "status": "missing_arms",
            "as_of": result["as_of"],
            "reported_arms": sorted(stats),
        }
    means = {
        variant: stats[variant]["sum"] / stats[variant]["n"] for variant in VARIANTS
    }
    if not all(math.isfinite(mean) for mean in means.values()):
        return {"status": "non_finite_metric", "as_of": result["as_of"]}
    return {
        "status": "ok",
        "as_of": result["as_of"],
        "means_ms": means,
        "exposures": {variant: stats[variant]["n"] for variant in VARIANTS},
    }


def assess(comparison):
    warehouses = comparison["warehouses"]
    for provider, evidence in warehouses.items():
        outcome = evidence["result"]
        if outcome["status"] == "invalid_nan_json":
            return (
                "HOLD",
                f"{provider} returned NaN to Flagsmith, and the results task could not save it as JSON.",
            )
        if outcome["status"] == "missing_arms":
            return (
                "HOLD",
                f"{provider} results omitted expected arm metrics after the warehouse stored the events.",
            )
        if outcome["status"] != "ok":
            return (
                "HOLD",
                f"{provider} did not return a finite result ({outcome['status']}).",
            )
    baseline, candidate = (evidence["result"] for evidence in warehouses.values())
    if (
        not means_match(baseline["means_ms"], candidate["means_ms"])
        or baseline["exposures"] != candidate["exposures"]
    ):
        return "HOLD", "Warehouses returned different aggregates for identical events."
    if baseline["exposures"] != dict.fromkeys(VARIANTS, 1):
        return (
            "HOLD",
            "Both warehouses disagree with the expected one exposure per arm.",
        )
    expected = comparison["expected_means_ms"]
    if expected is not None and not means_match(baseline["means_ms"], expected):
        return "HOLD", "Both warehouses disagree with the fixture's known result."
    return (
        "PASS",
        "Both warehouses returned matching aggregates for the verified event stream.",
    )


def means_match(left, right):
    return all(
        math.isclose(left[variant], right[variant], rel_tol=1e-9, abs_tol=1e-9)
        for variant in VARIANTS
    )


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument(
        "--fixtures",
        type=Path,
        default=ROOT / "fixtures.json",
        help="Replay this JSON fixture file",
    )
    parser.add_argument(
        "--report", type=Path, help="Write the JSON report to this path"
    )
    parser.add_argument(
        "--keep",
        action="store_true",
        help="Leave this run's isolated Docker lab running",
    )
    args = parser.parse_args()
    name = f"warehouse-parity-{uuid4().hex[:10]}"
    lab = Lab(name)
    try:
        cases = load_fixtures(args.fixtures)
        if args.report and not args.report.parent.is_dir():
            raise ValueError(f"Report directory does not exist: {args.report.parent}")
    except (OSError, ValueError, TypeError, OverflowError, KeyError) as exc:
        print(f"Invalid input: {exc}", file=sys.stderr)
        return 2
    try:
        print(f"Starting isolated lab {name}", flush=True)
        lab.compose(
            "--progress", "quiet", "up", "-d", "--wait", "--wait-timeout", "180"
        )
        base = lab.endpoint("flagsmith", 8000, "/health/liveness/")
        ingestion = lab.endpoint("ingestion", 8080, "/health")
        print(f"Flagsmith dashboard: {base}", flush=True)
        admin, project, warehouses = initialise(base, ingestion)
        comparisons = []
        for case in cases:
            print(f"Replaying {case['name']} through both SDK paths", flush=True)
            result = replay_case(lab, base, admin, project, warehouses, case)
            result["verdict"], result["reason"] = assess(result)
            comparisons.append(result)
            for provider, evidence in result["warehouses"].items():
                outcome = evidence["result"]
                summary = outcome.get("means_ms", outcome["status"])
                print(
                    f"  {provider:<12} {evidence['event_count']} events verified | {summary}",
                    flush=True,
                )
            print(f"  {result['verdict']}: {result['reason']}", flush=True)

        verdict = "HOLD" if any(r["verdict"] == "HOLD" for r in comparisons) else "PASS"
        report = {
            "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
            "versions": {
                "flagsmith": "2.295.2",
                "python_sdk": "6.6.0",
                "clickhouse": "25.8.24.21",
                "ingestion_server": "0.6.0",
            },
            "data": "synthetic SDK traffic",
            "verdict": verdict,
            "cases": comparisons,
        }
        if args.report:
            args.report.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")
        return 1 if verdict == "HOLD" else 0
    except (
        RuntimeError,
        subprocess.CalledProcessError,
        OSError,
        ValueError,
        KeyError,
    ) as exc:
        print(f"INCONCLUSIVE: {exc}", file=sys.stderr)
        return 2
    finally:
        if args.keep:
            print(
                f"Lab kept running. Stop it with docker compose -p {name} down --volumes.",
                flush=True,
            )
        else:
            try:
                lab.compose("--progress", "quiet", "down", "--volumes", capture=True)
            except subprocess.CalledProcessError:
                print(f"Could not stop Docker lab {name}", file=sys.stderr)


if __name__ == "__main__":
    sys.exit(main())
