# ML models

## Purpose

Train and evaluate two Spark MLlib linear regressions (a bootstrap run on the archive before the replay, then a daily retraining in the batch layer) and publish their coefficients for the speed layer: the expected-players model (basis of the Roblox trend score) and the +3 h player projection. Not responsible for applying the models to live data (that is [speed](../speed/README.md)).

## Owner

Package D, see [owners](../README.md#owners).

## Status

| module | status | notes |
|---|---|---|
| expected players model (Roblox) | implemented | |
| +3 h projection model (per platform) | implemented | |
| projection evaluation (`model_health`) | implemented | |
| archive dataset (`build_dataset`) | implemented | the bootstrap's input and `notebooks/eda_simple.ipynb`'s |
| bootstrap training (script on the archive) | implemented | `infra/models/bootstrap.json`; results in [Bootstrap results](#bootstrap-results) |
| daily retraining (batch step) | implemented | |

## Inputs

- Bootstrap run: the [archive dataset](#archive-dataset), built from the collector raw archive ([collector § Raw record](../collector/README.md#raw-record)); players, votes and metadata (`genre_l1`, `created`) come from the recorded responses.
- Daily retraining: [`game_metrics_hourly`](../contracts/mongodb-collections.md#game_metrics_hourly) (training and evaluation days), [`games`](../contracts/mongodb-collections.md#games) (`genre_l1`, `created`), [`game_metrics`](../contracts/mongodb-collections.md#game_metrics) (5-minute `players` of the evaluation day, the 24 h before it (references) and the 3 h after it (targets), for the projection evaluation).

## Outputs

- [`model_coeffs`](../contracts/mongodb-collections.md#model_coeffs) - coefficients and preprocessing, one document per model and platform per training run: `source = 'retrain'` written by the daily retraining; `source = 'bootstrap'` written by the bootstrap run to the repository file (below), which `mongo-init` loads.
- [`model_health`](../contracts/mongodb-collections.md#model_health) - projection evaluation, one document per platform per training run, with the same `source`.

## Design / rules

### Training runs

One training function (`train_run`) is used by both runs. Its input is hourly rows in the shape of `game_metrics_hourly`, 5-minute buckets, game metadata, the training days and the evaluation day; its output is the `model_coeffs` documents (with the evaluation of the expected-players model) and the `model_health` documents. Both runs build the hourly rows with the batch layer's hourly aggregation (`aggregate_game`), so data processing and features are identical: for the same data and `E` they give the same documents apart from `source` (checked by a test).

**Rule for one run** (evaluation day `E`):

- Days are UTC days of event time. A day is **complete** for a platform when at least `MIN_HOURS_PER_DAY` of its hours (`config.py`) have an hourly row of that platform; the rule is one function, used by both runs.
- The projection targets of the last hours of `E` lie in the 3 hours after it, so a run needs closed hours up to the end of `E` + 3 h.
- The training days are complete days among the 6 days before `E` (at most 7 days in total), at least 2 (with `E`, at least 3 complete days).
- The models are fitted on the training days and evaluated on `E`, which the fit never sees. The served model is this fit; there is no refit that includes `E`.
- Input ranges (one function, `read_ranges`): hourly rows from the first training day - 7 d (trailing window; it also covers the 24 h projection reference of the first training hour) to the end of `E` + 3 h; 5-minute buckets from the start of `E` - 24 h - 20 min (the 24 h reference with its 15 min tolerance on `observed_at`, which lies up to 5 min after `ts`; this also covers the "same time yesterday" baseline) to the end of `E` + 3 h + 15 min.
- Per model and platform: fewer than `MIN_TRAIN_ROWS` training rows, a constant feature column (singular normal equations) or a numerical failure of the fit (`FitFailed`) gives no document for that pair; the other pairs go on. Any other error of the fit (Spark or Py4J down) fails the run.
- Fit: Spark MLlib `LinearRegression`, intercept, `regParam = 0`, solver `normal` (ordinary least squares), on one partition so a repeated fit gives the same coefficients. The feature vectors are built by ml from the [common](../common/README.md) feature dictionaries in the order of `preprocessing.features`; Spark gets ready vectors, with no one-hot pipeline. The evaluation runs in plain Python with the common prediction on the stored coefficients, the code speed scores with.

**Bootstrap run** (script started by hand, its output committed to the repository):

- Step 2 after the [archive dataset](#archive-dataset): reads its files, with no replay, Kafka or MongoDB input. Refuses a directory without `manifest.json`.
- Fixed days in configuration: training 6-9 Nov 2026 (4 complete days; 5 Nov is partial), `E` = 10 Nov 2026.
- Checks before training, each failure an error that leaves the old file in place: the manifest's archive range covers the first training day up to the end of `E` + 3 h; every training day and `E` is complete for both platforms (9 Nov has a gap of about 2 h and passes); the 3 hours after `E` have hourly rows. A pair that gets no document is also an error.
- Writes no database: it writes the `model_coeffs` and `model_health` documents (`source = 'bootstrap'`) to `infra/models/bootstrap.json` in canonical Extended JSON (`Date`, `int` and `double` keep their BSON types), which is committed. [`mongo-init`](../infra/README.md#mongodb) loads it at every start of the stack, so the speed layer scores from the first minute of the replay, also after the MongoDB volume is lost.
- Runs in the Spark image (command in [RUNNING.md](../RUNNING.md#running-each-area)); logs one line of quality per pair.
- Every model document passes the common model check ([common § Design](../common/README.md#design--rules)) before the file is written; a failing one is an error.
- Re-run it and commit the new file only when the features or the training change.
- Its evaluation on 10 Nov is the main result reported for the analytical module.
- Small known difference: the mock and the producers drop repeated observations and the mock skips data older than its freshness limits, so hourly rows from the archive can differ slightly from those of a replay.

**Daily retraining** (a step of the [batch cycle](../batch/README.md#batch-cycle)):

- `E` is the latest day whose end + 3 h is covered by the closed hours, i.e. by the latest `hour_ts` in `game_metrics_hourly` + 1 h. The trigger uses event time only (AGENTS.md rule 8).
- State comes from MongoDB, per model and platform: a pair is trained only when `model_coeffs` has no `retrain` document with `trained_at` = end of `E`. A restart is safe, and a pair that failed is retried in the next cycle without retraining the others.
- Per platform: an incomplete `E` or missing hours after it means no training of that platform's pairs in this cycle; incomplete training days drop out of the window; fewer than 2 complete training days means waiting. Each reason is logged as a warning once per pair and `E`.
- Reads the ranges of `E` from `game_metrics_hourly`, `game_metrics` and `games` with pymongo into plain Python rows; pandas and a Spark DataFrame only for the fit (the image has no MongoDB Spark Connector).
- Writes with `source = 'retrain'`, each model document checked first with the common model check (a failing one raises and fails the step, nothing of that pair is written), the documents of one pair in one transaction (`model_coeffs` and, when its evaluation scored targets, `model_health`). Switched off with `ML_RETRAIN=off` (e.g. for the demo): with no `retrain` document, speed keeps using the bootstrap model. A failed run changes nothing: speed keeps using the previous model.
- During one replay of the archive the model changes a few times, so `trend_score` and `projection_3h` of different days come from different models.

**Storage**: coefficients and preprocessing are stored together in one `model_coeffs` document per model and platform, so the speed layer can rebuild features exactly. `trained_at` is the end of `E` (event time, not the wall clock), so a replay gives the same documents; a run repeated for the same `E` and `source` replaces its documents (retraining: upsert on the unique keys; bootstrap: `mongo-init` replaces the whole bootstrap set with the file's). Speed uses the model chosen by the [model selection rule](../contracts/mongodb-collections.md#model_coeffs): the latest `retrain` model, otherwise the bootstrap model.
- **In-sample use of the bootstrap model**: during a replay of 6-10 Nov the bootstrap model scores days it was trained on. This only affects the displayed values; reported quality comes only from evaluation days the fit never saw. Each retrained model uses only days before its `E`.

### Archive dataset

Built once by hand (`python -m gametrend.ml.build_dataset`, [RUNNING.md](../RUNNING.md#running-each-area)) from the collector raw archive into `gametrend-data/derived/` (not committed); read by the bootstrap run and by `notebooks/eda_simple.ipynb`.

- Path of a raw record: recorded response -> ingestion parsers (event time = `requested_at`) -> shared contract check -> events -> batch `aggregate_game` (hourly rows) and batch `game_buckets` (5-minute buckets, the same ones `aggregate_game` computes its hours from); `meta` events -> the `games` fields as speed builds them. Only the feeds with hourly or metadata fields are read (`roblox_games`, `roblox_votes`, `steam_players`, `steam_appdetails`).
- Files (Parquet, absent values null, timestamps UTC):
  - `hourly.parquet`: rows with the fields of [`game_metrics_hourly`](../contracts/mongodb-collections.md#game_metrics_hourly);
  - `buckets_5m.parquet`: `platform`, `id`, `ts`, `observed_at`, `players`, `visits`, meaning as in [`game_metrics`](../contracts/mongodb-collections.md#game_metrics), nothing derived (no growth, scores or votes);
  - `games.parquet`: one row per game with the fields of [`games`](../contracts/mongodb-collections.md#games), the latest observation (newest `observed_at` wins, an equal one does not overwrite, as speed's upsert);
  - `manifest.json`: archive range (first and last record, first and last hour), window size, rows per file, per-feed record counters (`records`, `unusable` attempts without data, `dropped` by the parsers, `invalid` events, `events`), late events, unreadable lines and files. No wall-clock time, so the same archive gives the same manifest.
- These files are internal to ml, not a contract.
- Whole archive, no day filter: the runs choose their days.
- Processed in windows of consecutive hours (default 6, `--window-hours`), each with the hour before it for the `new_visits` predecessor, so only one window of events is in memory; the result does not depend on the window size. An event of an already aggregated hour is counted as late and left out (none expected: the collector files a record under the hour of its `requested_at`).
- Not the same as a replay: the producers' and the mock's filters (repeated observations, freshness) are not applied (see Bootstrap run).
- Each file is written under a temporary name and renamed when complete; the old manifest is removed first and the new one written last, so a directory with a manifest always holds one complete build. Readers refuse a directory without a manifest.
- Progress: one log line per UTC day (counters and seconds); the wall clock is read only for this log.

### Expected players model (Roblox only)

- Target and features: [model features](../contracts/mongodb-collections.md#model-features) (context only: hour, weekend, genre, game age, trailing level, like ratio). The game's own recent growth is excluded, so the model is not circular; only earlier observations are used.
- Genre levels: the `genre_l1` values of the training rows after every filter below, sorted; the first is the reference. A genre whose games all drop out gives no (empty) column. A genre unseen in training gets all zeros, like the reference.
- Weekend instead of day of week: with day of week the evaluation day `E` is always a weekday the fit has never seen (training covers at most the 6 days before it); every window of 2 or more training days can hold weekdays and weekend days. A retraining window without a weekend day (or without a weekday) has a constant `weekend` column and gives no document, so the previous model stays (see [training runs](#training-runs)).
- Training rows follow the same absence rules as the [trend score](../contracts/mongodb-collections.md#metric-definitions): a row without `created` or with fewer than 24 hourly documents in its trailing window is left out.
- Evaluation: the fit is tested on `E` (R2, RMSE, sample count), stored as `r2`, `rmse`, `n_eval` in its `model_coeffs` document; scales as defined in the [contract](../contracts/mongodb-collections.md#model_coeffs).

### +3 h projection (one model per platform)

- Target and features: [model features](../contracts/mongodb-collections.md#model-features) (current level, the level yesterday at the same time and at the target time, target hour). On the log scale the model can learn "now times yesterday's change over the next 3 h" (`level + level_21h - level_24h`); the earlier 3 h slope model lost to the "same time yesterday" baseline (Roblox MAE 754 against 541). Trained on hourly documents, applied to 5-minute documents: the references lie at whole-hour offsets in both cases, so the features are the same up to the 15-minute reference tolerance.
- Training rows need the target hour document and both reference hour documents (exactly 24 h and 21 h before) with players above zero, as in the [projection absence rules](../contracts/mongodb-collections.md#metric-definitions). A game seen for less than a day has no projection.
- Applied by the speed layer to every 5-minute document where [`projection_3h`](../contracts/mongodb-collections.md#game_metrics) is defined.
- Evaluation (each training run, written to `model_health`): on `E`, the run applies the fitted coefficients itself, with the same feature function as speed, to every 5-minute bucket where a projection is defined (bootstrap: `buckets_5m` of the [archive dataset](#archive-dataset); retraining: `game_metrics`); the target is the actual `players` of the bucket at `ts + 3h`. It does not depend on speed having written `projection_3h`. The feature and projection function lives in [common](../common/README.md), shared by speed and ml. MAE in players against two baselines on exactly the same targets: **same as now** (`players` at `ts`) and **same time yesterday** (`players` at `ts + 3h - 24h`). Only targets where all three values exist are scored; `n` is the sample count.

### Bootstrap results

The run that produced the committed `infra/models/bootstrap.json` (training 6-9 Nov, `E` = 10 Nov). The numbers are in that file; this summary explains them.

| model | metric | value |
|---|---|---|
| expected players (Roblox) | `r2` (log scale) / `rmse` (players) / `n_eval` | 0.956 / 8313 / 36333 |
| projection, Roblox | MAE model / same as now / same time yesterday (`n`) | 452 / 872 / 555 (375447) |
| projection, Steam | MAE model / same as now / same time yesterday (`n`) | 1553 / 5427 / 1303 (55602) |

- Expected players: `trailing_level` carries the model (coefficient 1.00); `weekend` adds about 50 % (coefficient 0.40); genre, age and like ratio change little. Without `weekend` the same run gave `r2` 0.940.
- Projection, Roblox: beats both baselines.
- Projection, Steam: beats "same as now", loses to "same time yesterday". The loss comes from false zeros of the Steam API (many games report 0 players for a few minutes at once): about 2 % of the scored buckets have a false 0 now (the model then projects almost 0) and 1 % a false 0 as target, together about 28 % of the model's error. On buckets with neither, the model and "same time yesterday" are level (MAE 1145 against 1177). A zero reference no longer enters the features (it multiplied the projection by thousands); current and target zeros are a data-quality issue left open, see [Open questions](#open-questions).

## Code map

| path | what it contains |
|---|---|
| `src/gametrend/ml/config.py` | training settings: `MIN_HOURS_PER_DAY`, `MAX_TRAIN_DAYS`, `MIN_TRAIN_DAYS`, `MIN_TRAIN_ROWS`, `BOOTSTRAP_TRAIN_DAYS`, `BOOTSTRAP_EVAL_DAY`, `BOOTSTRAP_FILE`; builder settings: `DEFAULT_WINDOW_HOURS`, `DEFAULT_RAW_DIR`, `DEFAULT_OUT_DIR`, `FEEDS`, file names |
| `src/gametrend/ml/dataset.py` | archive dataset logic, no file access: `parse_record`, `hourly_event`, `LatestMeta`, `aggregate_window`, `windows`, `build` -> `BuildResult` (optional `on_events`: each window's events, for the [demo backfill](../demo/README.md)) |
| `src/gametrend/ml/build_dataset.py` | entry point `python -m gametrend.ml.build_dataset [--raw] [--out] [--window-hours]`: reads the archive hour files (`archive_reader`, also used by the demo backfill), `write_dataset` (atomic Parquet files, manifest, per-day log), Parquet schemas |
| `src/gametrend/ml/training.py` | one training run, pure logic: `complete_days`, `missing_hours`, `evaluation_day`, `retrain_days`, `read_ranges` -> `Ranges`, `TrainingData`, `histories`, `genre_levels`, `expected_rows`, `projection_rows`, `vectorize`, `constant_columns`, `fit_coeffs`, `evaluate_expected`, `evaluate_projection`, `train_run` -> `RunResult` (`PairResult`s, skipped pairs); `PAIRS` (= common `MODEL_PAIRS`), `Skipped`, `FitFailed` |
| `src/gametrend/ml/spark_fit.py` | `spark_fit(spark)`: the MLlib fit; numerical failures -> `FitFailed` |
| `src/gametrend/ml/sources.py` | `FileSource` (archive dataset files cut to the ranges, `manifest`), `MongoSource` (the three collections), both -> `TrainingData`; `normalize_row`, `games_index` |
| `src/gametrend/ml/bootstrap.py` | entry point `python -m gametrend.ml.bootstrap [--data] [--out]`: `manifest_problems`, `data_problems`, `run`, canonical Extended JSON output, quality summary |
| `src/gametrend/ml/retrain.py` | `retrain_step` (the batch step, collaborators injected) -> `RetrainReport`, `platform_days`, `MongoModelStore` (`has_coeffs`, `write` in a transaction) |

## Tests

Commands: [RUNNING.md](../RUNNING.md#running-tests). `tests/ml/`, no network, no Docker; recorded payloads from `api_test/responses/` and synthetic raw records.

- archive dataset: every feed parsed from a raw record (event time = `requested_at`, Steam appid from the URL), attempts without data, Steam without stats (no event, no drop), parser drops, contract failures, impossible dates, a feed without hourly fields refused; event tuples; latest metadata (newest wins, equal keeps the first, whole field set, `games` names and types); windows; buckets of the predecessor hour left out, exact copies dropped; windows of 1-7 h equal to one window over everything (midnight, a gap over 1 h, a counter reset); per-day counters, archive range, late events; each window's events handed to `on_events` after its rows;
- files: three Parquet files and a manifest that matches them, types and nulls kept (missing never 0), window size not changing the files, an interrupted build leaving no manifest and no temporary files, the per-day log, an empty archive as an error.
- training runs (`tests/ml/training_helpers.py`: synthetic data as builder files, as fake MongoDB collections and as rows; a numpy least-squares stand-in for the Spark fit): complete-day threshold, missing hours, `E` needing 3 h after it, the retraining window, read range boundaries; rows (cold start, no `created`, genre levels after the filters, projection target and references); vectorizing, constant columns, too few rows, `FitFailed` skipped and other fit errors propagated, non-finite coefficients; `r2` on the log scale and `rmse` in players, projection MAE against both baselines on the same targets; documents of a run, a skipped pair not stopping the others;
- bootstrap: manifest range, a 2 h gap passing, a mostly missing day and missing hours after `E` as errors, canonical Extended JSON round trip, no manifest, the old file kept on error, a skipped pair as an error, a model failing the common model check as an error with no file written;
- retraining step: no aggregates, once per `E`, waiting for `E` + 3 h, only missing pairs, an incomplete `E` warned once, a skipped pair retried, an infrastructure error failing the step, the platform rules; `MongoModelStore` refusing a model that fails the common model check before any database access;
- the same documents from the bootstrap run (files) and the retraining (fake MongoDB) for the same data and `E`;
- `spark` marker: the MLlib fit equals numpy least squares and repeats exactly, a constant column skipped before Spark, the same-documents test with the Spark fit.

## Open questions

- Steam false zeros: treat a Steam `players` of 0 as missing unless the game reports 0 for the whole hour. This changes the [metric definitions](../contracts/mongodb-collections.md#metric-definitions) and the processing of every area that reads `players` (speed, batch), not the models.
