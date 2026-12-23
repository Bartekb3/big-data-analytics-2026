# Speed layer

## Purpose

Consume Kafka events with Spark Structured Streaming and keep 5-minute game metrics and game metadata in MongoDB up to date, including growth, `new_visits`, the Roblox trend score and the +3 h projection. Not responsible for training models ([ml](../ml/README.md)) or for long-term history ([batch](../batch/README.md)).

## Owner

Package B, see [owners](../README.md#owners).

## Status

| module | status | notes |
|---|---|---|
| streaming job (Kafka -> `game_metrics`, `games`) | in-progress | verified on the mock |
| conditional upsert writer | in-progress | verified on the mock |
| live scoring: growth, `new_visits` | in-progress | verified on the mock |
| live scoring: trend score, projection | in-progress | unit tests and the `mongo` test; not run on the mock yet |

## Inputs

- [`roblox.snapshots`, `steam.players`](../contracts/kafka-topics.md) - all event kinds.
- [`game_metrics`](../contracts/mongodb-collections.md#game_metrics) - history needed for growth, `new_visits` and the projection's reference levels.
- [`model_coeffs`](../contracts/mongodb-collections.md#model_coeffs) - per model and platform, the model chosen by the [model selection rule](../contracts/mongodb-collections.md#model_coeffs) (latest `retrain`, otherwise `bootstrap`), read at the start of each micro-batch.
- [`games`](../contracts/mongodb-collections.md#games) - `genre_l1`, `created` of the Roblox games of the micro-batch, one `find` with `$in` per micro-batch; only when an `expected_players` model is chosen.
- [`game_metrics_hourly`](../contracts/mongodb-collections.md#game_metrics_hourly) - the trailing values of the trend score per Roblox game and hour present in the micro-batch, one aggregation per micro-batch over the 7 days before each of those hours (see [Scoring](#scoring)); only when an `expected_players` model is chosen.

## Outputs

- [`game_metrics`](../contracts/mongodb-collections.md#game_metrics) - 5-minute documents.
- [`games`](../contracts/mongodb-collections.md#games) - metadata from `meta` events.

## Design / rules

### Event roles

- `game` events supply the player history (`players` <- `playing`, `visits`, `favorites`, `updated`).
- `votes` events only enrich the same time bucket (`up`, `down`).
- `sort` events are archived for the daily tracked-set rebuild and never write player counts; speed counts and drops them.
- `meta` events upsert `games`.
- Steam `players` events write `players`.

### Reading Kafka

- One streaming query subscribes to both topics, with one checkpoint (`SPEED_CHECKPOINT_DIR`, see [infra](../infra/README.md#volumes)). Spark only reads `topic` and `value` (as a string); everything else happens in plain Python inside `foreachBatch`, on the micro-batch collected to the driver.
- Records are validated with the same contract check the producers use ([common](../common/README.md)); the platform comes from the topic. An invalid record is counted and dropped and never stops the stream.
- `startingOffsets=earliest`: a start without a checkpoint processes everything still in Kafka, so `growth_24h` has references at once.
- `maxOffsetsPerTrigger` (`SPEED_MAX_OFFSETS_PER_TRIGGER`, default 50 000, counted over all partitions of both topics) bounds the micro-batch collected on the driver. At the [event volume](../infra/README.md#disk-sizing) that is about 24 minutes of data; it takes about 100 MB in Python (plus about 25 MB in the JVM and about 25 MB of history), well within the speed container's memory.

### Buckets and deduplication

- One `game_metrics` document per `(platform, id)` and 5-minute bucket (see [`ts`](../contracts/mongodb-collections.md#game_metrics)).
- Within a bucket, the latest event of each kind wins by its original observation timestamp. Older observations are rejected even if they arrive later.
- `observed_at` guards player data, `votes_observed_at` guards vote data, `games.observed_at` guards metadata. The same rule applies to Steam.
- Before writing, a micro-batch is reduced to at most one event per kind, game and bucket (`games`: per game), so `bulk_write(ordered=False)`, whose order is not defined, never holds two competing writes. Player events follow the common `latest_per_bucket` rule. Ties that rule leaves open never depend on arrival order: player events with equal `observed_at`, `players` and `visits` go to higher `favorites`, then later `updated`; `votes` with equal `observed_at` go to higher `up`, then higher `down`; `meta` with equal `observed_at` go to the larger serialized content.
- Each kind owns a group of fields and writes the whole group: the fields the observation has are `$set`, the group's other fields are `$unset`. A newer observation therefore never keeps a derived value (`new_visits`, `growth_*`) or optional metadata of an older one. Speed only unsets fields it writes itself, so this does not conflict with [conventions § Keys and writes](../contracts/conventions.md#keys-and-writes).

| kind | collection | guard | field group |
|---|---|---|---|
| Roblox `game` | `game_metrics` | `observed_at` | `players`, `visits`, `favorites`, `updated`, `new_visits`, `growth_1h`, `growth_3h`, `growth_24h`, `trend_score`, `projection_3h` |
| Roblox `votes` | `game_metrics` | `votes_observed_at` | `up`, `down` |
| Steam `players` | `game_metrics` | `observed_at` | `players`, `growth_1h`, `growth_3h`, `growth_24h`, `projection_3h` |
| Roblox `meta` | `games` | `observed_at` | `name`, `genre_l1`, `genre_l2`, `description`, `created` |
| Steam `meta` | `games` | `observed_at` | `name`, `genres`, `description` (from `short_description`), `released` |

- A `votes` event that arrives before the `game` event of its bucket creates the document without `players`; the later `game` event fills it.
- `id`, `visits`, `favorites`, `up` and `down` are written as BSON `Long` (`Int64`) even when the value fits 32 bits, as the [contract](../contracts/mongodb-collections.md) requires; timestamps as BSON `Date`.

### Conditional upsert pattern

Writes go through `foreachBatch` with `pymongo` `bulk_write(..., ordered=False)`; the Spark connector's plain upsert cannot express the timestamp guard.

```python
UpdateOne(
    {"platform": p, "id": i, "ts": bucket,
     "observed_at": {"$not": {"$gte": obs_ts}}},   # matches missing, null or older
    {"$set": {"observed_at": obs_ts, <present fields of the group>},
     "$unset": {<absent fields of the group>: ""}},
    upsert=True)
```

If a newer observation already exists, the filter does not match, the upsert tries to insert a duplicate key and fails with `E11000`. This is the expected "older observation rejected" outcome: count it, do not retry it. Any other write error fails the micro-batch (see [Recovery](#recovery)).

### Scoring

- Growth and `new_visits` follow the [metric definitions](../contracts/mongodb-collections.md#metric-definitions), using the shared code from [common](../common/README.md#how-speed-and-batch-call-the-metric-functions).
- One micro-batch can hold many buckets of one game (dozens in an accelerated replay). Speed reduces them with `latest_per_bucket` and computes them as one chain: the first bucket against MongoDB, every next one against the previous bucket of the micro-batch. Never each bucket separately against MongoDB.
- History is read from `game_metrics` once per micro-batch and platform, by `ts` (the index), with projection `{platform, id, ts, observed_at, players, visits}`. Ranges per game:
  - predecessor for `new_visits` (Roblox only): `ts` in `[first ts - 1 h - 5 min, first ts]`; the predecessor itself is chosen in Python as the latest document with `visits` and `ts` strictly before the first bucket;
  - growth references: `ts` in `[first observed_at - h - 20 min, last observed_at - h + 15 min]` for h = 1 h, 3 h, 24 h. The extra 5 minutes cover `observed_at` lying up to 5 minutes after `ts`;
  - reference levels of `projection_3h`: `ts` in `[first ts - k h - 20 min, last ts - k h + 15 min]` for k = 24, 21 (anchored on `ts`, see [model features](../contracts/mongodb-collections.md#model-features)). The 24 h range lies almost entirely within the 24 h growth range, so mainly the 21 h range adds reading.
- The ranges of all games are merged (closed ranges; overlapping and touching ones become one) into one query `{platform, id: {$in: games}, $or: [merged ts ranges]}`. In normal operation that is a few ranges; one late event of one game adds only its own narrow ranges instead of stretching one min..max window over every game. Every range is read for every game of the query, which reads somewhat more than needed; the exact choice is made by the pure functions.
- MongoDB history is merged with the micro-batch buckets through `latest_per_bucket` before `growths`, so a newer version of a bucket wins.
- Trend score (Roblox) and `projection_3h` follow the [metric definitions](../contracts/mongodb-collections.md#metric-definitions) and [model features](../contracts/mongodb-collections.md#model-features), using the shared feature and prediction code in [common](../common/README.md#design--rules). They are computed with the other fields of the `game` / `players` group, so a newer observation recomputes them, or removes them when they are now absent. An absent model or feature input gives an absent field, never 0.
- Models: read once per micro-batch and chosen by the selection rule; a chosen document that fails the common model check counts as no model (no fallback to another document) and is logged as a `WARNING model invalid: ...` in every micro-batch.
- `projection_3h` references at 1 h, 2 h and 3 h come from the same merged history as growth (MongoDB plus the micro-batch).
- Trailing values (`trailing_level`, the cold-start count, `like_ratio`): MQL keeps only the window filter, `$ln` and `$top`. The window bounds `[H - 7 d, H)` per target hour H are computed in Python and put into the pipeline; per game and H the aggregation returns the raw parts (count of documents with `players`, sum of `ln(1 + players)`, `up` / `down` of the latest document with `up + down > 0`), and the common function that training also uses turns them into the values. A game without hourly documents in the window gets no row and is a cold start.
- Known limitation (`trailing_level`, `like_ratio` live): they use the hourly documents that exist when the bucket is scored; the latest hour or two are usually not aggregated yet by batch, so the live value lags the training value slightly.

### Micro-batch log

One log line per micro-batch, to see whether speed keeps up (in an accelerated replay a micro-batch of 50 000 events must finish within a few tens of seconds): `batch_id`; events per kind (`game`, `players`, `votes`, `meta`, `sort`, `invalid`); number of games; the chosen model per model and platform (`source` and `trained_at`, `none` or `invalid (...)`); history documents read, `games` documents read and rows of the hourly aggregation; milliseconds for the MongoDB read, the computation, the writes and in total; per collection `matched`, `modified`, `upserted` and `rejected (older or already written)`. Durations are measured in the I/O layer only; no processing logic reads a clock.

### Recovery

- A speed-only outage resumes from the speed checkpoint ([infra](../infra/README.md#design--rules)) as long as it is shorter than the [Kafka retention](../contracts/kafka-topics.md#topic-settings).
- A longer outage: `failOnDataLoss=false`, so Spark logs a data-loss warning and continues from the oldest offset still in Kafka instead of stopping for good. The job logs this setting at startup.
- Fail fast: any error other than `E11000` (MongoDB unreachable, timeout, another write error) raises from `foreachBatch`, the query stops and the process exits non-zero. There are no retries inside the job. The container restarts by itself ([infra](../infra/README.md#design--rules)) and Spark repeats the micro-batch from the checkpoint.
- Timestamp-conditional upserts make replays safe; a unique index alone would let an old replay overwrite newer values. In a repeated micro-batch, the documents already written have the same guard timestamp, so they are rejected and the derived fields are computed identically.
- A high `rejected (older or already written)` count in the first micro-batches after a restart or a replay is normal: it counts the speed's own documents written before the failure.

## Code map

| path | what it contains |
|---|---|
| `src/gametrend/speed/__main__.py` | entry point, `python -m gametrend.speed` |
| `src/gametrend/speed/config.py` | `Settings`, `settings_from_env` (`KAFKA_BOOTSTRAP`, `MONGO_URI`, `SPEED_CHECKPOINT_DIR`, `SPEED_MAX_OFFSETS_PER_TRIGGER`) |
| `src/gametrend/speed/job.py` | Spark and MongoDB I/O: `start_query` (Kafka source options, `foreachBatch`, checkpoint), `make_handler` (collect + process + log), `MongoStore` (models, history and `games` reads, hourly aggregation, `bulk_write`), invalid-model warnings, `main` |
| `src/gametrend/speed/parse.py` | Kafka records -> `PlayerEvent`, `VotesEvent`, `MetaEvent` with UTC `datetime`s and `games` field names; counts per kind and `invalid` |
| `src/gametrend/speed/models.py` | `select_models` (selection rule + common `check_model`) -> `ModelSet` (`chosen`, `labels`, `invalid`), `Model`, `MODEL_PROJECTION` |
| `src/gametrend/speed/windows.py` | `predecessor_range`, `growth_range`, `level_range`, `game_ranges`, `merge_ranges`, `history_filter`, `HISTORY_PROJECTION`; `games_filter`, `GAMES_PROJECTION`; `target_hours`, `trailing_pipeline` |
| `src/gametrend/speed/scoring.py` | `reduce_players`, `reduce_votes`, `reduce_metas`, `score_game` (`new_visits` chain, growth, model scores), `model_scores`, `GameContext`, `game_contexts`, `games_by_id`, `trailing_by_game`, `history_by_game`, `score_players` |
| `src/gametrend/speed/writes.py` | field groups, `guarded_upsert` (`$set`/`$unset`, `Int64`), `player_op`, `votes_op`, `meta_op`, `summarize` (E11000 counted, other errors raise `WriteFailed`) |
| `src/gametrend/speed/microbatch.py` | `process_batch` (one micro-batch against an injected store), `history_filters`, `read_trend_inputs`, `BatchReport`, `format_report` |

## Tests

Commands: [RUNNING.md](../RUNNING.md#running-tests). `tests/speed/`, no network, no Docker; MongoDB is replaced by a fake store.

- parsing: every kind of both platforms, `meta` with missing optional fields, `sort` dropped, broken JSON, missing or mistyped fields, impossible dates, unknown topic; every event ingestion builds from the recorded payloads in `api_test/responses/` parses without an invalid one;
- ranges: predecessor, growth and level-reference bounds, references at both tolerance edges, merging in normal operation, one late event, disjoint, nested and touching ranges; the `games` filter; the hourly pipeline's bounds and windows from Python;
- models: latest `retrain` over a later `bootstrap`, the latest `bootstrap` without a retrain, per model and platform, an invalid chosen model as no model without fallback, documents that cannot be ordered, unknown pairs;
- scoring: several observations per bucket, ties independent of order, chains with and without a predecessor, predecessor strictly before the first bucket, reset, the 1 h gap boundary, Steam without visits, growth from history and from the micro-batch, a newer bucket version winning over MongoDB, zero and missing references, current zero (-100), each game against its own history; projection with references anchored on `ts` (from MongoDB and from the micro-batch) and absent with fewer than 2 or without a model; trend score with the common features and the trailing values of the bucket's hour, absent without a model, without `created`, on cold start and without hourly documents; no scores without `players`, zero players scored; Steam without a trend score; hourly rows through the common function;
- writes: `$set` / `$unset` per group (including `trend_score` and `projection_3h`), vote and player groups kept apart, Steam fields only, `Int64` types, the votes guard and bucket, `games` with missing optional fields, E11000 counted, other write errors and write concern errors raising;
- micro-batch: one history query per platform, a whole micro-batch end to end (with and without models), one models read, one `games` find and one aggregation per micro-batch and none without an `expected_players` model, an invalid model giving no field, an empty micro-batch, the log line and the invalid-model warning;
- `spark` marker: the `foreachBatch` handler on a local Spark DataFrame;
- `mongo` marker (`tests/speed/test_trailing_mongo.py`): the hourly aggregation on a real MongoDB equals `HourlyHistory.trailing` of training (window edges, hours without `players` or votes, `0 / 0` votes, a game without documents, another platform, two target hours).

## Open questions

- The [dashboard](../dashboard/README.md) ranks Roblox games by `trend_score`, which is absent for games in cold start (fewer than 24 hourly documents), without `created`, or when no valid model exists. How to rank those games, e.g. by `growth_1h`? Decision: owner D.
