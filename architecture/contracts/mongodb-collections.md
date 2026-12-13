# MongoDB collections

**Producers and consumers:** per collection, see the writer and readers columns below.

Database `gametrend` (deployment: see [infra](../infra/README.md#design--rules)). General rules (types, keys, missing values, upserts) are in [conventions.md](conventions.md).

| collection | writer | readers | retention |
|---|---|---|---|
| [`game_metrics`](#game_metrics) | speed (insert/update), batch (retention delete) | speed (history for growth and projection), batch (tracked-set ranking), dashboard, common history reads, ml (projection evaluation), matching (data time) | 14 days |
| [`game_metrics_hourly`](#game_metrics_hourly) | batch | ml, speed (trend score features), dashboard, common history reads | whole project |
| [`games`](#games) | speed (from `meta` events) | speed (trend score features), matching, ml, dashboard | whole project |
| [`tracked_games`](#tracked_games) | batch (daily rebuild) | ingestion, matching | rebuilt daily |
| [`bv_matches`](#bv_matches) | matching (rebuild per run) | batch (tracked set), dashboard | whole project |
| [`model_coeffs`](#model_coeffs) | ml (daily retraining in batch); infra `mongo-init` (bootstrap model from the repository) | speed, dashboard (model quality) | whole project |
| [`model_health`](#model_health) | ml (daily retraining in batch); infra `mongo-init` (bootstrap evaluation from the repository) | dashboard | whole project |
| [`ingest_stats`](#ingest_stats) | ingestion | none yet | TBD |

## `game_metrics`

5-minute metrics per game. One document per `(platform, id, ts)`.

| field | type | meaning |
|---|---|---|
| `platform` | string | `'roblox'` / `'steam'` |
| `id` | Long | game id |
| `ts` | Date | start of the 5-minute bucket (`floor(observation ts / 5 min)`) |
| `observed_at` | Date | observation time of the player data in this document |
| `votes_observed_at` | Date | observation time of the vote data (Roblox) |
| `players` | int | concurrent players (Roblox `playing`, Steam `players`) |
| `visits` | Long | cumulative visits (Roblox) |
| `new_visits` | int | visits since the previous observation, see [metric definitions](#metric-definitions) (Roblox) |
| `favorites` | Long | cumulative favourites (Roblox) |
| `updated` | Date | last developer update of the game (Roblox) |
| `up`, `down` | Long | cumulative votes (Roblox) |
| `growth_1h`, `growth_3h`, `growth_24h` | double | percentage growth, see [metric definitions](#metric-definitions) |
| `trend_score` | double | Roblox only, see [metric definitions](#metric-definitions) (including when it is absent) |
| `projection_3h` | double | players expected at `ts + 3h`, see [metric definitions](#metric-definitions) (including when it is absent) |

Steam documents carry only `players` (plus keys, `observed_at`, growth and `projection_3h`). A document can exist without `players` (votes arrived first); readers must handle that.

```js
db.game_metrics.createIndex({ platform: 1, id: 1, ts: 1 }, { unique: true })
db.game_metrics.createIndex({ platform: 1, ts: -1 })    // "Trending now": latest bucket across games
```

## `game_metrics_hourly`

Hourly aggregates computed from the Parquet master dataset; authoritative for history older than the `game_metrics` retention. One document per `(platform, id, hour_ts)`, only for closed hours.

| field | type | meaning |
|---|---|---|
| `platform`, `id` | string, Long | game key |
| `hour_ts` | Date | start of the UTC hour |
| `players` | int | last player observation of the hour |
| `peak_players` | int | max player observation of the hour |
| `new_visits` | int | sum of the valid visit deltas of the 5-minute buckets of the hour, see [metric definitions](#metric-definitions); absent when the hour has no valid delta (Roblox) |
| `updated` | Date | last `updated` value of the hour (Roblox) |
| `up`, `down` | Long | last non-null vote observation of the hour (Roblox) |

```js
db.game_metrics_hourly.createIndex({ platform: 1, id: 1, hour_ts: 1 }, { unique: true })
```

## `games`

Game metadata, upserted from `meta` events.

| field | type | meaning |
|---|---|---|
| `platform`, `id` | string, Long | game key |
| `name` | string | game name |
| `genre_l1`, `genre_l2` | string | Roblox genres |
| `genres` | array of string | Steam genres |
| `description` | string | Roblox description / Steam `short_description` |
| `created` | Date | Roblox creation date |
| `released` | Date | Steam release date (00:00 UTC) |
| `observed_at` | Date | observation time of this metadata version (guards against older replays) |

```js
db.games.createIndex({ platform: 1, id: 1 }, { unique: true })
db.games.createIndex({ platform: 1, genre_l1: 1 })
```

## `tracked_games`

The set of games the producers poll, built by the [tracked set rules](../batch/README.md#tracked-set-rules).

| field | type | meaning |
|---|---|---|
| `platform`, `id` | string, Long | game key |
| `is_clone_candidate` | bool | Steam clone candidate, or Roblox game present in `bv_matches` |
| `poll_minutes` | int | `5` or `15` |

```js
db.tracked_games.createIndex({ platform: 1, id: 1 }, { unique: true })
```

## `bv_matches`

Steam -> Roblox "possible counterpart" pairs.

| field | type | meaning |
|---|---|---|
| `steam_id` | Long | Steam `appid` |
| `roblox_id` | Long | Roblox `universeId` |
| `confidence` | double | 0..1 match confidence |
| `title_score` | double | 0..1 title similarity |
| `desc_score` | double | 0..1 description similarity; absent when a description was empty |
| `matched_at` | Date | data time of the latest matching run that produced the pair (the latest `observed_at` in `game_metrics`, not the wall clock) |
| `roblox_name` | string | name of the Roblox game in the search result of that run |
| `search_players` | int | `playerCount` of the Roblox game in that search result: a single reading, not a time series; absent when the result had none |

Every pair carries `roblox_name` and `search_players`, tracked or not. An untracked Roblox game (no document in [`games`](#games)) has no other name or player data; for a tracked game, `games` and `game_metrics` are the current source.

```js
db.bv_matches.createIndex({ steam_id: 1, roblox_id: 1 }, { unique: true })
db.bv_matches.createIndex({ roblox_id: 1 })           // Roblox details -> its Steam counterparts
```

## `model_coeffs`

Model coefficients and preprocessing.

**Model selection** (speed, dashboard): per `model` and `platform`, the `retrain` document with the latest `trained_at`; if there is none, the `bootstrap` document. A bootstrap model is trained on days that a replay passes again, so its `trained_at` can be later than that of the retrained models; `source` therefore decides before `trained_at`. A chosen document counts as **no model** (there is no fallback to another document) when the keys of `coeffs` are not exactly `preprocessing.features` plus `intercept`, all finite numbers, or when `preprocessing.features` holds a name that [Model features](#model-features) does not define for that model (for `expected_players`, with its `preprocessing.genre_levels`). ml never writes such a document.

| field | type | meaning |
|---|---|---|
| `model` | string | `'expected_players'` / `'projection_3h'` |
| `platform` | string | `'roblox'` / `'steam'` |
| `source` | string | `'bootstrap'` (shipped in the repository, loaded at startup) / `'retrain'` (daily retraining) |
| `trained_at` | Date | end of the evaluation day of the training run (event time, not the wall clock) |
| `coeffs` | object | `{ <feature>: <coefficient>, intercept: <double> }`, feature names in [Model features](#model-features) |
| `preprocessing` | object | `{ features: [<feature>, ...], genre_levels: [<genre_l1>, ...] }`: the features the model was trained with, and (`expected_players` only) the genre levels seen in the training rows |
| `train_from`, `train_to` | Date | first and last training day (00:00 UTC) |
| `r2`, `rmse`, `mae`, `n_eval` | double, double, double, int | `expected_players` evaluation on the evaluation day: `r2` on the log1p scale (the scale of the fit), `rmse` and `mae` in players (prediction converted with `max(0, exp(prediction) - 1)`), number of scored rows; all absent when the evaluation day has no scorable rows, `r2` also absent when the scored targets do not vary |
| `r2_trailing`, `rmse_trailing`, `mae_trailing` | double | `expected_players` only: the same scores, on the same rows, of the "trailing level" baseline (the feature `trailing_level` as the prediction: as many players as over the last 7 days); absent under the same conditions |

```js
db.model_coeffs.createIndex({ model: 1, platform: 1, source: 1, trained_at: -1 }, { unique: true })
```

## `model_health`

Evaluation of the +3 h projection on the evaluation day of a training run, one document per platform and run.

| field | type | meaning |
|---|---|---|
| `platform` | string | |
| `source` | string | as in [`model_coeffs`](#model_coeffs) |
| `evaluated_at` | Date | end of the evaluation day (event time); equals `trained_at` of the run |
| `mae_model` | double | MAE in players of `projection_3h` |
| `mae_now` | double | MAE of the "same as now" baseline |
| `mae_yesterday` | double | MAE of the "same time yesterday" baseline |
| `rmse_model`, `rmse_now`, `rmse_yesterday` | double | RMSE in players of the same three predictors |
| `r2_model`, `r2_now`, `r2_yesterday` | double | R² of the same three predictors on the `log1p` scale (the scale of the fit, as `r2` of `expected_players`); absent when the targets do not vary |
| `n` | int | number of scored targets, the same for all three predictors |

```js
db.model_health.createIndex({ platform: 1, source: 1, evaluated_at: -1 }, { unique: true })
```

## `ingest_stats`

Producer counters (data freshness, API errors). Not written yet, and no area reads it: the dashboard's health page takes freshness from `game_metrics` ([dashboard § Health](../dashboard/README.md#health)).

| field | type | meaning |
|---|---|---|
| `ts` | Date | counter interval |
| `feed` | string | producer feed name |
| `ok` | int | records sent |
| `dropped` | int | records dropped by validation |
| `errors` | int | API errors |

```js
db.ingest_stats.createIndex({ feed: 1, ts: 1 }, { unique: true })
```

## Metric definitions

Semantics of derived fields. Speed and batch must compute them identically (shared code in [common](../common/README.md)).

- **Observations** are taken per 5-minute bucket: of several observations of a game in one bucket, the one with the latest `observed_at` counts. Equal `observed_at` is decided by the values (higher `players`, then higher `visits`, a missing value lowest), never by arrival order.
- **Growth** (`growth_1h`, `growth_3h`, `growth_24h`): `(current - reference) / reference * 100`, where the reference is the observation with `players` whose `observed_at` is nearest to the current `observed_at` minus 1 h / 3 h / 24 h, at most 15 minutes away (the boundary included; a tie goes to the earlier observation). Absent when the reference is zero or either observation is missing. A latest player count of zero is valid (-100).
- **`new_visits`**: nonnegative difference between the `visits` of a bucket and of its predecessor, the nearest earlier bucket with `visits`. Absent when the counter decreased (a reset), when there is no predecessor, or when the predecessor is more than 1 hour older on `observed_at` (exactly 1 hour still counts). Never negative, never a sum of cumulative counters. A delta belongs to the hour of its (later) bucket.
- **Known limitation (`new_visits` live):** speed computes deltas in arrival order. A bucket that arrives after a later bucket of the same game (replay, restart; events of one game share a Kafka partition, so this does not happen in normal operation) makes the live value too high, and observations with equal `observed_at` are resolved by arrival order in speed. The hourly value from batch is authoritative.
- **Model prediction**: `intercept + sum(coeffs[f] * x[f])` over the features of the document, with the `model_coeffs` document of the model and platform chosen by the [model selection rule](#model_coeffs). A feature without a coefficient contributes 0 (reference levels, a genre unseen in training). Features: [Model features](#model-features).
- **Trend score** (Roblox): `players / max(1, exp(prediction) - 1)`, with the `expected_players` model. Above/below 1 means above/below expected activity, not rising/falling; growth gives direction. Steam games have no trend score. Absent when: there is no valid `expected_players` model (see [model selection](#model_coeffs)); the document has no `players`; `games` has no `created` for the game; or the game has fewer than 24 `game_metrics_hourly` documents with `players` in the 7 days before the document's hour (cold start).
- **Projection** (`projection_3h`, both platforms): `max(0, exp(prediction) - 1)`, with the `projection_3h` model of the platform. Absent when: there is no valid model for the platform (see [model selection](#model_coeffs)); the document has no `players`; or one of the two reference points (24 h and 21 h before, see [model features](#model-features)) is missing or has zero players (as for growth: a false zero of the API would blow the prediction up). A current count of zero is valid. The dashboard shows `projection_3h` of the latest 5-minute document.
- **Saturation**: the number of matched Roblox games of a Steam game and their total latest players (see [dashboard](../dashboard/README.md#matched-games)).

### Model features

Feature names used in `model_coeffs.coeffs` and `preprocessing.features`, and how they are computed for a 5-minute document at `ts` with `players` (speed, ml evaluation) or for an hourly document at `hour_ts` (ml training, with `hour_ts` in place of `ts` and the hourly `players`). `log1p(x) = ln(1 + x)`. One-hot features are 1 for the matching level and 0 otherwise; the first level of each group is the reference and has no feature.

| model | feature | value |
|---|---|---|
| `expected_players` | `hour_1` .. `hour_23` | UTC hour of `ts` |
| | `weekend` | 1 when the UTC date of `ts` is a Saturday or Sunday (weekdays are the reference) |
| | `genre_<genre_l1>` | for each level in `preprocessing.genre_levels`; a game without `genre_l1` has all zeros |
| | `age_days` | `(ts - created)` in days (double), from [`games`](#games) |
| | `trailing_level` | mean of `log1p(players)` of the game's `game_metrics_hourly` documents with `players` and `hour_ts` in `[hour(ts) - 7 d, hour(ts))` |
| | `like_ratio` | `up / (up + down)` of the latest `game_metrics_hourly` document in the same window that has `up` and `down` with `up + down > 0`; 0.5 when there is none |
| `projection_3h` | `level` | `log1p(players)` of the document |
| | `level_24h` | `log1p(players)` of the reference point at `ts - 24 h` (yesterday, same time as now) |
| | `level_21h` | `log1p(players)` of the reference point at `ts - 21 h` (yesterday, same time as the target `ts + 3 h`) |
| | | the reference point at `ts - k h` is the observation with `players` whose time is nearest to `ts - k h`, at most 15 minutes away (the growth reference rule); 5-minute documents for speed and evaluation, hourly documents (exact hours) for training |
| | `target_hour_1` .. `target_hour_23` | UTC hour of `ts + 3 h` |

Training targets: `expected_players` - `log1p(players)` of the row; `projection_3h` - `log1p(players)` at `ts + 3 h` (training: the hourly document of `hour_ts + 3 h`).
