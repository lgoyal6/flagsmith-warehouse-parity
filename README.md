# Flagsmith Warehouse Parity

A read-only migration check for an existing self-hosted Flagsmith experiment. Compare PostgreSQL and ClickHouse over the same experiment window and learn whether a discrepancy starts in the warehouse rows or in Flagsmith's metric calculation.

Built for **Toggle Wars Track 03**, Build on Open Source Flagsmith.

## Check an existing experiment

The command supports self-hosted Flagsmith 2.295.2 and a PostgreSQL/ClickHouse pair with the Flagsmith events schema. Backfill the candidate warehouse before running the check. Use read-only credentials scoped to the relevant experiment events table on each warehouse. Supply credentials through the environment:

- `FLAGSMITH_ADMIN_API_KEY` or `FLAGSMITH_TOKEN` for access to the experiment and its metrics.
- `PARITY_POSTGRES_DSN` for the PostgreSQL connection.
- `PARITY_CLICKHOUSE_DSN` for the ClickHouse HTTP(S) connection. Its read-only user must permit the query settings Flagsmith uses, for example a user with `readonly=2` and a table-scoped `SELECT` grant.

With [Docker](https://docs.docker.com/compose/install/) and [uv](https://docs.astral.sh/uv/getting-started/installation/) installed:

```sh
uv run --script compare.py \
  --flagsmith-url https://staging.example.com \
  --environment "$FLAGSMITH_ENVIRONMENT" \
  --experiment 42 \
  --until 2026-11-28T20:00:00Z \
  --report parity-report.json
```

`--environment` is the Flagsmith environment SDK key stored on the events. Both warehouses must contain events for that same key. The default table is `flagsmith_exp.events` on each side. For the bundled PostgreSQL warehouse, pass `--postgres-table public.experimentation_sdkexperimentationevent`. The optional `--until` fixes the exclusive cutoff for repeated checks. Without it, the check uses experiment completion time or the latest elapsed second for a running experiment. It reads at most 100,000 matching rows per warehouse by default and refuses to certify a truncated comparison. Narrow the window or set `--max-events` explicitly if needed.

| Exit | Meaning |
|---:|---|
| 0 | **PASS**. The events and metric aggregates match in this window. |
| 1 | **HOLD**. The event data or metric aggregates differ. |
| 2 | **INCONCLUSIVE**. The check could not certify the comparison. |

The tool issues GET requests to Flagsmith and SELECT queries to both warehouses. It generates SQL from the pinned Flagsmith release in a network-disabled container. It compares exposure rows and metric rows for exposed identities, including duplicate rows, then compares the per-arm sample count, sum, and sum of squares Flagsmith uses for inference. Aggregate comparisons allow a relative or absolute tolerance of `1e-9`. A HOLD lists missing or extra rows by event type, or names the arm, metric, and changed aggregate. Its next action includes the same cutoff for the follow-up check. Credentials and individual identities stay out of the report. Run on a settled, backfilled window to avoid late-arriving events changing it mid-check.

The event comparison uses the exact window boundaries. The aggregate query retains each provider's native Flagsmith binding, including ClickHouse's whole-second timestamp precision. A calculation discrepancy can therefore come from how a provider applies the window as well as how it aggregates metric values. PASS covers the checked rows and statistics, with evidence required for at least two analyzed arms and any currently allocated arms.

To exercise the migration workflow with an isolated, already-running staging experiment, run `uv run --script verify_migration.py`. The verifier repairs an intentionally incomplete backfill and then removes a deliberately malformed staging sample. It reruns the exact same comparison window after each repair and expects PASS. It also checks that experiment metadata, persisted results, and warehouse configuration are unchanged by the comparison.

## Use GMI Cloud as an experiment workload

With `GMI_API_KEY` set in the environment and inference available on that account, run:

```sh
uv run --script verify_migration.py --gmi --evidence gmi-report.json
```

The staging experiment uses Flagsmith to assign synthetic identities to Gemma 4 26B or Qwen3.8 Flash. It sends the same six public, synthetic billing questions to both models, alternates request order, records end-to-end response time and exact-answer correctness, and limits each completion to 128 tokens. The verifier compares the results after an incomplete and then complete warehouse backfill. It also confirms the resulting aggregates with the Flagsmith results API. The 12-request run verifies telemetry migration and reports descriptive observations. It is too small to choose a model for production.

### Verified live GMI run

| Model | Exact answers | Mean end-to-end latency |
|---|---:|---:|
| Gemma 4 26B | 6 / 6 | 599.7 ms |
| Qwen3.8 Flash | 6 / 6 | 2,103.1 ms |

The audit returned HOLD when ClickHouse was missing one inference latency row. Filling that row returned PASS on the same window, with all 36 exposure, latency, and correctness events matching. Both metric aggregates were also verified against the Flagsmith results API on the PostgreSQL source. These observations are from one small staging run. See [GMI Cloud inference setup](https://www.gmicloud.ai/en/developers).

## Reproduce through SDK ingestion

Install [Docker with Compose](https://docs.docker.com/compose/install/) and [uv](https://docs.astral.sh/uv/getting-started/installation/), then run:

```sh
uv run --script replay.py --report parity-report.json
```

The command creates a disposable Docker project, starts self-hosted Flagsmith, configures PostgreSQL and ClickHouse environments, and replays the fixtures through the official Python SDK. It binds the API and ingestion service to dynamically assigned localhost ports. The lab is removed after the run. Use `--keep` to inspect its logs or databases before removing it with the printed Compose command.

| Exit code | Meaning |
|---:|---|
| 0 | Every comparison passed |
| 1 | At least one comparison returned **HOLD** |
| 2 | The run was inconclusive because input, setup, delivery, or verification failed |

The included suite intentionally returns **1** on the pinned releases. Its malformed-event case is a regression fixture.

Run all verdict tests without Docker:

```sh
uv run --with flagsmith==6.6.0 --with clickhouse-connect==1.11.0 \
  --with 'psycopg[binary]==3.3.9' --with 'openai>=2,<3' python -m unittest -v
```

## Verified result

| Fixture | PostgreSQL | ClickHouse | Verdict |
|---|---|---|---|
| Two arms, valid latency samples | Control 80 ms, treatment 60 ms | Control 80 ms, treatment 60 ms | PASS |
| Extra 180 ms event before treatment exposure | Treatment 60 ms | Treatment 60 ms | PASS |
| Extra treatment sample with the string `"NaN"` | Treatment 30 ms | No result payload. The background task failed to save `NaN`. | HOLD |

For the last case, the check verified the same five warehouse records, including the malformed measurement, before requesting results. The PostgreSQL warehouse treated the sample as zero. ClickHouse returned a non-finite aggregate, and Flagsmith's results task could not save it to its PostgreSQL JSON column. The read API returned a pending payload even after the refresh retries failed. The check verifies that task failure for the affected experiment and returns HOLD.

The runner waits past the final event's second before refreshing. The ClickHouse driver's whole-second cutoff can otherwise exclude a newly delivered event. This keeps the two checks distinct.

## Customize the check

Copy [fixtures.json](fixtures.json) and change its samples, then use `--fixtures PATH`. Each case has a unique lowercase `name`, `observations` for both arms, and optionally `before_exposure` samples and expected means. Samples are finite numbers in milliseconds or the literal string `"NaN"`. The runner creates a separate experiment for each case, finds matching SDK assignments, and checks that each warehouse has the expected event names, identities, and values. The JSON report includes an event fingerprint, response timestamps, and the verdict for each fixture.

These fixtures use one synthetic identity per arm to test attribution and aggregation. They establish warehouse behavior for the test cases. Estimating experiment lift or choosing a production winner requires a separate experiment with enough observations.

## Scope and upstream value

The fixtures exercise the Flagsmith 2.295.2 results API, the SDK 6.6.0 event path, self-hosted PostgreSQL storage, and the official Flagsmith ingestion server 0.6.0 writing directly to ClickHouse 25.8.24.21. The Kafka delivery path, managed Cloud, and other warehouse providers are outside the verified scope. Production workflows can reuse the fixture format by supplying synthetic or sanitized examples.

The same cases can serve as cross-provider regression inputs. Invalid numeric samples need a documented policy before their expected means can be locked down. Rejecting or excluding the bad sample would preserve the measured treatment latency in this fixture.

The [ClickHouse table definition](clickhouse.sql) is from [Flagsmith v2.295.2](https://github.com/Flagsmith/flagsmith/blob/v2.295.2/experimentation/clickhouse/events.sql) and uses the included BSD 3-Clause license. See the official [self-hosting guide](https://docs.flagsmith.com/experimentation/self-hosting) and [ingestion server](https://github.com/Flagsmith/ingestion-server).
