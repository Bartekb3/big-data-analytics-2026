# Common

## Purpose

Shared code that several areas must compute identically: metric definitions (bucketing, growth, `new_visits`), the history read across 5-minute and hourly data, the data time of a platform, the retention cutoff, and the Kafka event contract check used by the producers and by speed. Not a place for area-specific helpers.

## Owner

Package B, see [owners](../README.md#owners). Other areas consume it; changes in behaviour need review from the consuming owners.

## Status

| module | status | notes |
|---|---|---|
| metric functions (bucket, growth, `new_visits`) | in-progress | used by speed and batch |
| history read (`read_metrics`) | in-progress | used by dashboard (and ml if needed) |
| data time (`latest_observed_at`) | in-progress | used by dashboard and matching |
| retention cutoff | in-progress | used by batch retention and history read |
| model features and prediction (shared by speed and ml) | implemented | implements [model features](../contracts/mongodb-collections.md#model-features); used by ml and speed |
| model check (shared by speed and ml) | implemented | used by ml before writing a model and by speed after reading one |
| Kafka event contract check | in-progress | used by ingestion (before sending), speed and the batch sink (after reading) |

## Inputs

- [`game_metrics`](../contracts/mongodb-collections.md#game_metrics), [`game_metrics_hourly`](../contracts/mongodb-collections.md#game_metrics_hourly) - for history reads; `game_metrics` also for the data time.
- [Kafka topics](../contracts/kafka-topics.md) - the event format the contract check implements.

## Outputs

None (library code).

## Design / rules

- Metric functions implement the [metric definitions](../contracts/mongodb-collections.md#metric-definitions) exactly; speed and batch call the same functions on sequences of 5-minute buckets of one game, so live and hourly numbers agree.
- Metric functions take plain Python values (`int | None`, timezone-aware UTC `datetime`) and raise `ValueError` on NaN, `pd.NA`, numpy scalars or naive datetimes. Callers reading pandas or other loose sources convert explicitly with the normalisation helper first; a batch error must fail loudly, never write NaN.
- History reads go through one function, `read_metrics(db, platform, id, start, end)`, returning the points with times in `[start, end)` and choosing per UTC hour (`choose_per_hour`, pure): the hour's 5-minute documents from `game_metrics` if it has any, otherwise its `game_metrics_hourly` document. This does not depend on the history read and the batch retention job computing the same cutoff.
  - The rule is literal: documents without `players` (votes first) still count as the hour's 5-minute documents, so an hour holding only such documents is a gap, even when its hourly document has players.
  - A point (`HistoryPoint`) holds `ts` (bucket start or `hour_ts`), `players` (`None` when absent), `resolution` (`5min` / `1h`) and `updated` (Roblox; `None` when absent); no other field.
- Data time of a platform (`latest_observed_at(db, platform)`): the latest `observed_at` among the `game_metrics` documents of the platform in the 10 minutes (`LATEST_LOOKBACK`) up to its latest bucket. The latest bucket can hold only documents without player data (votes first), which have no `observed_at`. `None` without data. Matching takes the later of the two platforms as the data time of a run; the dashboard uses each platform's value and their maximum.
- Model features and prediction: one implementation of the [model features](../contracts/mongodb-collections.md#model-features) and the [model prediction](../contracts/mongodb-collections.md#metric-definitions), used by speed (live scoring) and ml (training rows and evaluation), so training and serving build identical features. Plain functions on plain values, like the metric functions.
  - A feature dictionary holds every numeric feature and only the one-hot features that are 1; the caller that needs a vector (ml) fills the absent ones with 0 in the order of `preprocessing.features`.
  - The functions return `None` where the contract says the trend score or projection is absent (no `created`, cold start, no `players`, a missing or zero projection reference).
  - `trailing_level`, `like_ratio` and the cold-start count come from `trailing_from_parts` (count of hourly documents with players, sum of their `log1p(players)`, `up` / `down` of the latest document with `up + down > 0`): it does the division, the neutral like ratio and gives the count. `HourlyHistory.trailing` (ml) computes the parts in Python, speed with a MongoDB aggregation ([speed § Scoring](../speed/README.md#scoring)); both end in this one function.
  - Model check (`check_model`): a `model_coeffs` document fits the feature functions when its (model, platform) is one of `MODEL_PAIRS`, the keys of `coeffs` are exactly `preprocessing.features` plus `intercept`, all finite numbers, and `preprocessing.features` lies within the names computed here (`expected_players`: for its `preprocessing.genre_levels`). Otherwise it raises `InvalidModel`. ml calls it before writing a model, speed after choosing one (a failing model counts as no model, see the [model selection rule](../contracts/mongodb-collections.md#model_coeffs)).
  - Projection references (`REFERENCE_OFFSETS` = 24 h, 21 h): training takes the hourly documents of exactly 24 h and 21 h before `hour_ts` (`hourly_refs`); on 5-minute data the reference is the observation with players nearest to the document's `ts` (bucket start) - k h within 15 minutes (`ObservationRefs`), as the contract words it; growth anchors on `observed_at` instead.
- Retention cutoff: start of the UTC hour of "now" minus the [`game_metrics` retention](../contracts/mongodb-collections.md). "Now" is data time, passed in by the caller ([conventions § Time](../contracts/conventions.md#time)). The retention can be overridden (e.g. shorter for the demo) but never below 25 h, because speed reads `game_metrics` back 24 h + 20 min for `growth_24h`.
- The Kafka contract check is the one implementation of the [event format](../contracts/kafka-topics.md): the producers drop what fails it, speed and the batch sink count and drop it. It also gives the consumers the contract's timestamp parsing (`parse_utc`, `parse_date`) and the type of every field (`field_types()`, from which batch derives the Parquet layout). A contract change is made there once, with the contract file.

### How speed and batch call the metric functions

Both work on the observations of one game, in time order:

1. `latest_per_bucket(observations)`: one `Observation` per 5-minute bucket.
2. `visit_deltas(buckets, previous)`: `new_visits` per bucket. `previous` is the latest earlier bucket with `visits` (speed: from `game_metrics`; batch: `last_with_visits` of the previous hour). A caller that splits a sequence into parts chains them by passing `last_with_visits(previous part)`; the result equals one call on the whole sequence.
3. `hourly_new_visits(deltas of one hour)` (batch): the hourly value, absent when no delta is valid.
4. `growths(buckets, history)` (speed): `history` is every observation known for the game, already merged with `buckets` through `latest_per_bucket`.

## Code map

| path | what it contains |
|---|---|
| `src/gametrend/common/metrics.py` | `Observation`; `bucket_start`, `hour_start`; `latest_per_bucket`, `last_with_visits`; `visit_delta`, `visit_deltas`, `hourly_new_visits`; `growth`, `find_reference`, `growths`; constants `BUCKET`, `MAX_VISIT_GAP`, `GROWTH_TOLERANCE`, `GROWTH_HORIZONS` |
| `src/gametrend/common/normalize.py` | `to_python` (NaN / NaT / `pd.NA` -> None, numpy scalars -> int / float, `pd.Timestamp` -> UTC `datetime`), `to_observation`; recognises pandas and numpy without importing them |
| `src/gametrend/common/kafka_contract.py` | `is_valid(platform, event)` (exactly the contract's fields, required ones present, types), `SCHEMA`; `field_types()` (field -> `int`, `str`, `iso`, `date`, `str_list`); `parse_utc`, `parse_date` (contract strings -> aware UTC `datetime`, `ValueError` on impossible dates); `TOPIC` (platform -> topic) and `PLATFORM_OF_TOPIC` |
| `src/gametrend/common/features.py` | `HourlyPoint`, `HourlyHistory` (`at`, `trailing` -> `Trailing`), `trailing_from_parts`, `check_model`, `InvalidModel`, `is_weekend`, `expected_players_features`, `projection_features`, `hourly_refs`, `ObservationRefs`, `reference_name`, `expected_players_names`, `projection_names`, `predict`, `to_players`, `trend_score`, `projection`; constants `EXPECTED_PLAYERS`, `PROJECTION_3H`, `MODEL_PAIRS`, `TRAILING_WINDOW`, `MIN_TRAILING_HOURS`, `NEUTRAL_LIKE_RATIO`, `PROJECTION_HORIZON`, `REFERENCE_OFFSETS` |
| `src/gametrend/common/history.py` | `HistoryPoint`, `choose_per_hour`, `read_metrics`, `latest_observed_at`; constants `FIVE_MIN`, `HOURLY`, `LATEST_LOOKBACK` |
| `src/gametrend/common/retention.py` | `retention_cutoff(now, retention)`; constants `GAME_METRICS_RETENTION`, `MIN_RETENTION` |

## Tests

Commands: [RUNNING.md](../RUNNING.md#running-tests). `tests/common/`, no network, no Spark; the `normalize` tests need pandas (dev group).

- buckets: boundaries, other time zones, naive datetimes rejected; one observation per bucket, ties decided by values in any input order;
- `new_visits`: chains with and without `previous`, reset, zero delta, buckets without `visits`, the 1 h gap boundary (1 h - 1 ms, 1 h, 1 h + 1 ms), counters above 2^31, a reset inside one bucket, unsorted input and NaN / `pd.NA` rejected, a sequence computed in parts equals the whole sequence (with hourly sums);
- hourly sum: only missing deltas give missing, zero deltas give 0, NaN and negative deltas rejected;
- growth: zero and missing reference, current zero (-100), the 15 min tolerance boundary, ties, references without players skipped, references from history, from the micro-batch and from both merged;
- normalisation: pandas and numpy missing values and scalars, a nullable `Int64` frame;
- model features: names without reference levels; trailing window boundaries (7 d inside, the hour itself outside), documents without players, like ratio (latest usable votes, neutral 0.5); duplicates and naive times rejected; expected-players values, weekend on Saturday and Sunday UTC (day boundaries), reference / unseen / missing genre, hour 0 and weekdays without one-hot, absence without `created` and on cold start (23 / 24 hours); projection values, target hour 0, absence without players or with a missing or zero reference, hourly and 5-minute references (15 min boundary, tie to the earlier); prediction ignoring features without a coefficient, trend score and projection formulas; trailing values from parts (division, neutral and `0 / 0` votes, an empty window, bad values rejected) equal to `HourlyHistory.trailing`; the model check accepting documents built from the names (and subsets) and rejecting an unknown pair, a missing or extra coefficient, a missing intercept, duplicates, features not computed here (including a reference genre), missing genre levels, non-finite or non-numeric coefficients;
- retention cutoff: full hour, mid hour, other retention, naive `now`, the 25 h minimum;
- history read (against an in-memory fake of pymongo): the per-hour choice, an hour with only documents without players (gap), zero and missing players, `updated` from both resolutions, unsorted and empty input, naive datetimes rejected, one game and the half-open range;
- data time: a latest bucket without `observed_at`, the 10 min lookback, no data;
- Kafka contract check: a valid event of every kind, missing, `null`, mistyped (including `bool` as integer) and extra fields, wrong timestamp formats, a kind of the other platform, non-object events, the topic maps; `field_types` covering every field and refusing one name with two types; `parse_utc` / `parse_date` including impossible dates.

## Open questions

None yet.
