# Demo data

## Purpose

Start the app in the middle of the recorded data without waiting for it to accumulate, then let it run faster than real time: a **fast backfill** fills MongoDB from the collector archive up to a chosen moment T0, as speed and batch would have, and from T0 on the normal pipeline runs on the [mock API](../mockapi/README.md) with an accelerated replay clock. Used for integration runs and for the live presentation. Not responsible for the accelerated replay itself (the mock's clock, ingestion's `--speed`, batch's cycle interval) or for any metric logic, which stays in speed, batch and common.

## Owner

Package A, see [owners](../README.md#owners).

## Status

| module | status | notes |
|---|---|---|
| fast backfill (`python -m gametrend.demo backfill`) | in-progress | unit tests; not run on the archive yet |
| accelerated replay from T0 | in-progress | existing settings of mockapi, ingestion and batch; see [RUNNING.md](../RUNNING.md#running-each-area) |

## Inputs

- The collector raw archive ([collector § Raw record](../collector/README.md#raw-record)), the feeds of the [ml archive dataset](../ml/README.md#archive-dataset), read with its reader.
- [`model_coeffs`](../contracts/mongodb-collections.md#model_coeffs): the models chosen by the selection rule (after `mongo-init`: the bootstrap models).

## Outputs

- [`game_metrics`](../contracts/mongodb-collections.md#game_metrics), [`game_metrics_hourly`](../contracts/mongodb-collections.md#game_metrics_hourly), [`games`](../contracts/mongodb-collections.md#games) up to T0, with exactly the documents speed and batch write (their own write operations). No new collection, field or format.
- Not written: Kafka and the [Parquet master dataset](../contracts/parquet-master.md) (see Design).

## Design / rules

**Fast backfill** (one pass in Python, no Kafka, Spark or replay):
- T0 is a full UTC hour; default: the first archive hour + 3 days (`--days`), or `--until`. Every archive hour before T0 is read; the event time is the record's `requested_at`, as for the archive dataset.
- The archive is processed in windows of consecutive hours (default 1 h, `--window-hours`), with the ml archive dataset's `build` (parsers, contract check, batch's `aggregate_game`). Per window:
  - `game_metrics_hourly`: the window's hourly rows (batch's functions);
  - `game_metrics`: the window's events as one speed micro-batch (`reduce_players`, `score_players`, `reduce_votes`), with the history speed would read from MongoDB kept in memory (the last 26.25 h of chosen buckets, which covers the 24 h growth and projection references and the `new_visits` predecessor);
  - `games`: speed's `reduce_metas`;
  - trend score context: the `games` values seen so far and the trailing window from the hourly rows seen so far (common `HourlyHistory.trailing`).
- One difference from a live run: every hour before a bucket's hour already has its hourly document (live, batch writes an hour some time after it closes). The result is otherwise equal to speed processing the same events, which a unit test checks; the window size does not change it.
- Writes: per window, hourly documents first, then `game_metrics` and `games`, with speed's guarded upserts and batch's whole-document upserts.
- The backfill refuses a database whose `game_metrics`, `game_metrics_hourly` or `games` hold documents: reset the storage first (`docker compose down -v`, which also deletes Kafka, the Parquet master dataset and the checkpoints; then `docker compose up -d`, which loads the bootstrap models).
- Kafka and Parquet stay empty before T0. Speed then starts from an empty topic and reads the backfilled history from MongoDB, so its first buckets have their growth and projection references. Batch recomputes the last hours behind the latest hourly document from Parquet ([batch](../batch/README.md)); an hour before T0 then has no player or vote event there (see the mock start below), so no backfilled hourly document is replaced. Parquet cannot simply be written here: the Spark file sink lists its files in `_spark_metadata`, and readers see only the files listed there.
- Not backfilled: `sort` events (the archive dataset has no sorts feed; speed does not use them).

**Accelerated replay from T0:**
- The mock starts at `REPLAY_A0 = T0 + 15 min`: its freshness limits for player and vote feeds are at most 15 min ([mockapi § Freshness limits](../mockapi/README.md#freshness-limits)), so it serves no player or vote observation from before T0, and batch never rewrites a backfilled hour. The quarter of an hour after T0 is not replayed.
- Speed factor `N`: `REPLAY_SPEED = N` (mock), `INGEST_SPEED = N` (ingestion), `BATCH_INTERVAL_S` about `3600 / N` (batch); commands in [RUNNING.md](../RUNNING.md#running-each-area).
- With T0 = first archive hour + 3 days, the first daily retraining runs when 3 complete days exist in `game_metrics_hourly` ([ml § Daily retraining](../ml/README.md#training-runs)); `ML_RETRAIN=off` disables it.

## Code map

| path | what it contains |
|---|---|
| `src/gametrend/demo/backfill.py` | pure logic: `Backfill` (state from window to window; `window(hours, hourly_rows, events)` -> `WindowResult`), `typed_events`, `HISTORY_KEEP` |
| `src/gametrend/demo/run.py` | one run: `run_backfill` (T0 checks, empty-database check, windows, report; collaborators injected), `archive_hours`, `default_until`, `window_ops` (speed's and batch's write operations), `MongoBackfillStore`, `RunReport`, `MOCK_START_OFFSET` |
| `src/gametrend/demo/cli.py` | entry point `python -m gametrend.demo backfill [--raw] [--until \| --days] [--window-hours]`; reads `MONGO_URI` |

## Tests

Commands: [RUNNING.md](../RUNNING.md#running-tests). `tests/demo/`, no network, no MongoDB; synthetic raw records of `tests/ml/helpers.py`.

- equal to speed: the `game_metrics` operations of the backfill (1 h windows) equal those of speed's `process_batch` over the same events in one micro-batch (projection with 24 h references and `growth_24h` included);
- window size: 1 h and 6 h windows give the same `game_metrics` operations, hourly rows and latest metadata;
- trend score: equal to the common features on the hourly rows before the hour and the `games` values, absent in cold start and without an expected-players model;
- state: history and hourly points bounded, windows in order, the latest metadata per game kept (an older replay ignored), `sort` events skipped;
- run: T0 rules (full hour, an hour before it, after the archive), only hours before T0 read, a non-empty database refused before reading, an invalid model warned and unused, the report and the mock start time, write operations of speed and batch;
- command line: `--until` needs a time zone, `--until` and `--days` exclude each other, missing `MONGO_URI`;
- ml archive dataset: `build` hands each window's events to `on_events` after its rows.

## Open questions

- Snapshot and restore of the backfilled state, if the backfill turns out too slow for repeated resets.
