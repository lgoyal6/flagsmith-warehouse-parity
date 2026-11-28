# Flagsmith Warehouse Parity

A repeatable check for teams changing the warehouse behind a Flagsmith experiment. Replay the same synthetic observations through both supported SDK event paths, check the records that land, and compare the public results API response before accepting the migration.

Built for **Toggle Wars Track 03**, Build on Open Source Flagsmith.

## Run the replay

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

Run the verdict tests without Docker using `uv run --with flagsmith==6.6.0 python -m unittest -v`.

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
