# Dashboard

## Purpose

Live Streamlit dashboard: trending games, game details with player history, growth and projection, Steam opportunities with their matched Roblox games, and a health page. Read-only; it never writes to MongoDB.

## Owner

Package D, see [owners](../README.md#owners).

## Status

| module | status | notes |
|---|---|---|
| "Trending now" view | in-progress | |
| game details (Roblox / Steam) | in-progress | |
| Steam opportunities + matched games | in-progress | |
| health page (data time, freshness, model health) | in-progress | |

## Inputs

- [`game_metrics`](../contracts/mongodb-collections.md#game_metrics), [`game_metrics_hourly`](../contracts/mongodb-collections.md#game_metrics_hourly) - player history, through the shared history read in [common](../common/README.md); the data time of each platform, through the shared data-time read in [common](../common/README.md); the latest documents for rankings and details.
- [`games`](../contracts/mongodb-collections.md#games) - names and metadata.
- [`bv_matches`](../contracts/mongodb-collections.md#bv_matches) - matched games.
- [`model_health`](../contracts/mongodb-collections.md#model_health), [`model_coeffs`](../contracts/mongodb-collections.md#model_coeffs) - model quality.

## Outputs

None.

## Design / rules

### Time

- Every view works in data time, never the wall clock. The data time of a platform is its latest `observed_at` in `game_metrics` (`latest_observed_at` in [common](../common/README.md)); the data time of the dashboard is the later of the two. The wall clock only schedules the refresh.
- The live views rerun every 60 s (`REFRESH_S`).

### Navigation

- Views: **Trending now**, **Game details**, **Steam opportunities**, **Health**.
- Game details are selected by `(platform, id)`. Selecting a row of a ranking, an opportunity or a tracked matched game opens that game's details: metadata, player history, growth and projection when available.
- Missing history or metrics ([shown as unavailable](../contracts/conventions.md#missing-values)) do not prevent opening details.

### Trending now

- Per game, the latest `game_metrics` document with `players` whose `observed_at` lies in `[data time of the platform - 20 min, data time of the platform]` (`TRENDING_WINDOW`). 20 min leaves room for a few polling cycles ([ingestion](../ingestion/README.md)) and a short gap. Games outside the window are not listed. The window is per platform, so a platform that lags behind the other does not drop out of its ranking.
- Roblox: games with a `trend_score` first, by trend score descending; the others below, by `growth_1h` descending (missing last); ties by id. Filter by `genre_l1` from `games` (default: all genres).
- Steam: by `growth_1h`, `growth_3h` or `growth_24h` (selectable, default `growth_1h`) descending, missing last; ties by id.
- Top 50 per list (`TOP_N`). Columns: name, current players, trend score and genre (Roblox), growth 1h / 3h / 24h, `projection_3h`.

### Game details

- Metrics of the latest `game_metrics` document with `players` (players, growth, trend score for Roblox) and its timestamp; metadata from `games`.
- Player chart from the [history read](../common/README.md), over 24 h or 7 d (default 24 h) ending at the data time of the game's platform. Points without `players` leave a gap.
- Projection: one point, `projection_3h` of the latest 5-minute document at its `ts + 3h`, joined to the last point with players by a dashed line; "projection unavailable" without it.
- Update markers (Roblox): a vertical line at every point whose `updated` differs from the previous known `updated`. Steam has no `updated`, so no markers.

### Steam opportunities

- Steam games released at most 90 days before the Steam data time and not after it (the matching [candidate rule](../matching/README.md#design--rules)), with latest players, growth 1h / 3h / 24h and saturation; ordered by the selected growth (default `growth_1h`) descending, missing last, then id.

### Matched games

- Selecting a Steam opportunity opens its Steam details and a matched-Roblox table. Read `bv_matches` by `steam_id`, look up `games` with `platform = 'roblox'` and `id = roblox_id` (`$lookup`, or a second `find` with `$in`), and attach the latest `game_metrics` document with a non-null `players` for that Roblox game. One row per matched Roblox ID, never one per historical observation.
- Each row shows a clickable name, latest players, `growth_3h`, creation date, confidence and the metrics timestamp.
- A matched Roblox game without a document in `games` (an untracked search hit) is shown in grey with `roblox_name` and `search_players` from [`bv_matches`](../contracts/mongodb-collections.md#bv_matches), noted as a single reading at `matched_at`; it has no details page, no history and no `growth_3h`. Order by latest players descending (missing values last), then Roblox ID.
- Roblox details list all linked possible Steam counterparts, each linking to its Steam details. For each Steam ID, show the same matched-Roblox table under **Other Roblox games matched to this Steam game**, excluding the current Roblox ID. Keep groups separate when a game has multiple Steam matches; no genre-based fallback or extra similarity model.
- Steam games with no matches show an empty matched-games table. Roblox games with no Steam match show their own metrics and **No Steam match found**.
- Saturation: match counts use distinct Roblox IDs for the selected Steam game; player totals use each matched game's latest available player count once (`search_players` for an untracked game). Show the number of matched games without player data and the number of untracked games next to the known-player total; never treat missing counts as zero. A successful match run with no matches gives count and total zero.
- User-facing labels are **matched games** or **possible counterparts**, never claims of verified clones or a proven Steam origin.

### Metrics shown

- Roblox games are ranked by trend score, Steam games by 1 h / 3 h / 24 h growth (see [metric definitions](../contracts/mongodb-collections.md#metric-definitions)).
- Model evaluation (`r2`/`rmse`, `model_health`) is shown as unavailable before enough history exists.

### Health

- The dashboard's data time, large at the top of the page.
- Per platform: its latest `observed_at` and how far it lags behind the dashboard's data time.
- Models in use: per (model, platform), the document chosen by the [model selection rule](../contracts/mongodb-collections.md#model_coeffs) (the same function as speed, `speed.models.select_models`), its source, age in data time, `r2`, `rmse`, `n_eval`; "none" or "invalid" when there is no usable model.
- +3 h projection: the latest `model_health` document per platform and source (bootstrap and retrain), its MAE against both baselines, `n`, age in data time, and whether it belongs to the projection model in use.
- **Known limitation:** when the whole pipeline stops, the data time stops moving but the lags between platforms stay 0, so the page still looks healthy. The large data time at the top shows it: with the auto-refresh it must move forward.

## Code map

| path | what it contains |
|---|---|
| `src/gametrend/dashboard/config.py` | constants (`TRENDING_WINDOW`, `TOP_N`, `STEAM_HORIZONS`, `DEFAULT_STEAM_HORIZON`, `HISTORY_RANGES`, `DEFAULT_HISTORY_RANGE`, `REFRESH_S`), `Settings`, `settings_from_env` (`MONGO_URI`) |
| `src/gametrend/dashboard/views.py` | pure row building: formatting (`UNAVAILABLE`, `fmt_*`); `freshness`; `current_docs`, `trend_rows`, `genre_options`, `rank_roblox`, `rank_steam`, `trend_table`; `projection_point`, `update_markers`, `history_range`, `last_with_players`; `matched_rows`, `matched_table`, `saturation`, `matches_by_steam`, `steam_ids_of`; `opportunity_rows`, `opportunity_table`; `model_rows`, `health_rows`, `model_table`, `health_table` |
| `src/gametrend/dashboard/store.py` | `DashboardStore`: read-only MongoDB queries (data times, recent metrics, latest document with players per game, games, matches, models, history) |
| `src/gametrend/dashboard/app.py` | Streamlit rendering of the four views, navigation, the auto-refreshed fragment, ECharts player chart (`st.echarts_chart`) |
| `src/gametrend/dashboard/live.py` | animated elements as inline Streamlit custom components: `live_tiles` (headline tiles), `live_table` (ranking table); values change in place on a rerun, missing values shown as unavailable |

## Tests

Commands: [RUNNING.md](../RUNNING.md#running-tests).

Test the query/assembly logic (row building, ordering, missing values) separately from Streamlit rendering. `tests/dashboard/test_views.py`, no MongoDB, no Streamlit:

- formatting: missing values as unavailable, zero shown as zero, age units;
- freshness: data time over both platforms, lags, a platform without data;
- trending: the window boundaries (20 min included, after data time excluded), latest document with players, Roblox blocks and ties, genre filter, top N, Steam horizons and an unknown horizon, missing fields kept absent;
- details: projection point, update markers (changes, missing `updated`), chart range, last point with players;
- matched games: tracked from `games` / `game_metrics`, untracked from the search reading, ordering with missing last, one row per Roblox id, exclusion, grey rows;
- saturation: distinct ids, missing not zero, untracked count, no matches;
- opportunities: the 90-day rule, undated games skipped, ordering per horizon, saturation per game, no data time;
- models: the selection rule, an invalid model, missing evaluation, latest health per platform and source, the model in use, age in data time.

## Open questions

None yet.
