# Clone matching

## Purpose

Find Roblox games that are possible counterparts ("clones") of new Steam hits and store them with a confidence score; export a labelling sample and evaluate the precision on it. Not responsible for displaying matches ([dashboard](../dashboard/README.md)).

## Owner

Package C, see [owners](../README.md#owners).

## Status

| module | status | notes |
|---|---|---|
| candidates and data time | in-progress | from `games` and `game_metrics` until the tracked set rebuild exists |
| Roblox search (mock API) | in-progress | |
| title / description scoring | in-progress | |
| `bv_matches` rebuild | in-progress | run by hand; the daily schedule in batch is not built |
| labelling export and evaluation | in-progress | |

## Inputs

- [`game_metrics`](../contracts/mongodb-collections.md#game_metrics) - the latest `observed_at` (both platforms), the data time of a run.
- [`games`](../contracts/mongodb-collections.md#games) - Steam `name`, `description` (`short_description`), `released`: the candidates; Roblox `description` and `created` of tracked search hits.
- Roblox search (`omni-search`), served by the [mock API](../mockapi/README.md) from the collector archive; the real API is the same request with another base URL. No other API is called.
- Later: [`tracked_games`](../contracts/mongodb-collections.md#tracked_games) (`is_clone_candidate = true`) as the candidate list, once the [tracked set rebuild](../batch/README.md#tracked-set-rules) exists; not read now.

## Outputs

- [`bv_matches`](../contracts/mongodb-collections.md#bv_matches).
- Labelling files (CSV, not a contract): written by the export, the labelled sample is committed to `docs/M3/matching/` (see [Evaluation](#evaluation)).

## Design / rules

### Data time and candidates

- **Data time** ("now", [conventions § Time](../contracts/conventions.md#time)): the latest `observed_at` in `game_metrics`, over both platforms (the documents of the latest buckets per platform). Not `games.observed_at`: ingestion sends `meta` only when metadata changes, so it can stand still for hours. The same value is the reference of the 90-day rule and the `matched_at` of the run.
- **Candidates**: Steam games in `games` released at most 90 days before data time and not after it (the same age rule as the [tracked set](../batch/README.md#tracked-set-rules)). Games without `released` or `name` are skipped. `games` does not record which games came from `popularnew`, so new top-100 chart games are candidates too; the collector did not search them, so they get an empty result.

### Data source: the mock API

- Matching works on the recorded archive through the mock API, so no data is fetched again from Roblox or Steam.
- The search query is the Steam `name` from `games`, unchanged. The mock answers only queries identical to a recorded one (any other query gets an empty result), and the collector searched exactly this title: on the archive, `name` equals the searched title for all 172 candidates with `appdetails` (checked 2026-12-12).
- Coverage of the archive: 175 candidates, 146 of them searched (the other 29 became candidates after the last search run and get no hits), 40 hits per query, 3744 distinct Roblox games, 698 of them tracked.
- Search window: every query was last recorded on 10 Nov 2026 between 09:03 and 09:06 UTC, and the archive ends on 11 Nov 2026 at about 17:00 UTC. A run gets the results of all searched candidates only when the mock's replay time is within this window (start the mock for the run with `REPLAY_A0` inside it); later the mock answers `503 end`. MongoDB may hold later data (data time is then later): only the searches need the window.
- At most one search request per second (for the real API's rate limit).
- **The run is aborted and the previous `bv_matches` stay unchanged** when a search call fails (any non-`200` answer, network error, unreadable body), when `game_metrics` has no observation (no data time), when there is no candidate, or when every search returns nothing (the mock's replay time is outside the search window; a rebuild would delete every match).
- The log line of a run splits the candidates into those with search hits and those with an empty result.

### Tracked and untracked hits

- **Tracked hit**: a Roblox game present in `games` (polled by the producers). It has `description` and `created`; the hard rule applies: Roblox `created` must be after the Steam release date, otherwise the hit is dropped (a tracked hit without `created` is kept: the rule cannot be applied). Scored on title and description.
- **Untracked hit**: not in `games`. The search result carries the name and the player count, but an empty description and no creation date, so it is scored on the title alone and the date rule cannot be applied. Untracked hits have more false positives (an older Roblox game with a similar title passes).
- The Roblox title is the `name` of the search result, for both kinds.

### Scoring

- Titles are normalised: bracketed tags such as `[UPD 3]` or `(...)`, emoji and punctuation removed, lower case. Words of a short stopword list (`simulator`, `legends`, `tycoon`, ...; `STOPWORDS` in `titles.py`) are removed before the comparison; a title made only of stopwords keeps all its words.
- `confidence = 0.5 * title_score + 0.5 * desc_score`.
  - `title_score`: fuzzy token-set ratio of the normalised titles (`rapidfuzz`, 0..1; 0 when a title has no word left).
  - `desc_score`: TF-IDF cosine similarity (`scikit-learn`, English stop words, 0..1) between the Steam `short_description` and the Roblox `description`; vocabulary/IDF fitted on the descriptions of the current candidates and their tracked hits.
  - If either description is empty (always for untracked hits), `confidence = title_score` and `desc_score` is absent.
- Pairs with `confidence` at or above the threshold of their group are stored, together with `title_score` and `desc_score`: **tracked 0.3, untracked 0.6** (`MATCHING_THRESHOLD_TRACKED`, `MATCHING_THRESHOLD_UNTRACKED`; defaults `DEFAULT_THRESHOLD_TRACKED`, `DEFAULT_THRESHOLD_UNTRACKED` in `config.py`).
- Two thresholds, chosen from the labelled sample with recall as the main metric (the dashboard labels every match a possible counterpart for the user to review): tracked hits (title, description, date rule) were all matches from 0.5 up, and 0.3 keeps every tracked match; untracked hits (title only) share words with unrelated games and were matches in only a minority of pairs even at 0.9-1.0, and 0.6 keeps every untracked match of the sample at low precision. The results per bin and per threshold are in the M3 report.
- A run rebuilds `bv_matches` in one transaction: every produced pair is upserted (whole document) with `matched_at` = data time, and pairs no longer produced are deleted.
- Every stored pair also carries the search result's `name` and `playerCount` (`roblox_name`, `search_players`, absent when the result has no valid count), so the dashboard can show untracked games, which have no document in `games`.

### Schedule

Run by hand, one command per run ([RUNNING.md](../RUNNING.md#running-each-area)). The daily schedule in [batch](../batch/README.md#daily) is not built yet. On the archive only runs inside the search window above produce matches.

### Evaluation

- **Export** (`export` command): the same searches and scoring as a run, without a threshold and without any MongoDB write. With `--dataset <dir>` it reads `games` and the data time from the archive dataset of [ml](../ml/README.md) (`games.parquet`; the latest `observed_at` of `buckets_5m.parquet`) instead of MongoDB, so it needs neither MongoDB, ingestion nor speed, only the mock for the searches. Files in the output directory (default `export/matching/`, ignored by git; existing files are not overwritten without `--force`):
  - `pairs.csv`: every scored pair, with its group (`tracked` / `untracked`) and confidence bin;
  - `sample.csv`: the stratified sample, with `bin_pairs` (all pairs of its group and bin) and an empty `label` column to fill with `1` (match) or `0`;
  - `candidates.csv`: every candidate, `search` = `hits` or `empty`, number of hits and of tracked hits, so the searched candidates are reported apart from those with an empty result.
- **Sample**: per group, confidence bins `<0.5`, `0.5-0.6`, ..., `0.9-1.0` (the last includes 1.0); 10 pairs drawn per bin and 5 below 0.5 (for the inspection of missed matches), fixed seed (`config.py`). A bin with fewer pairs is taken whole, nothing is drawn from other bins instead. About 110 pairs.
- **Labelled sample**: committed as `docs/M3/matching/sample.csv` (evidence for the report and the tests).
- **Report** (`evaluate` command): per group and bin, the number of labelled pairs, of matches, precision and the number of all pairs of the bin. Bins are sampled evenly, not in proportion to their size, so precision is reported per bin, never pooled over bins. The thresholds of both groups are chosen from this table.

## Code map

| path | what it contains |
|---|---|
| `src/gametrend/matching/__main__.py`, `cli.py` | entry point `python -m gametrend.matching run \| export \| evaluate`; exit 1 on an aborted run, an existing export or an invalid labelled file |
| `src/gametrend/matching/config.py` | constants (`DEFAULT_THRESHOLD_TRACKED`, `DEFAULT_THRESHOLD_UNTRACKED`, `CANDIDATE_MAX_AGE`, search path and pace, sample bins, sizes and seed), `Thresholds`, `Settings`, `settings_from_env` (`MONGO_URI`, unless reading a dataset; `MATCHING_API_URL`, `MATCHING_THRESHOLD_TRACKED`, `MATCHING_THRESHOLD_UNTRACKED`) |
| `src/gametrend/matching/candidates.py` | `SteamGame`, `data_now`, `to_steam_game`, `select_candidates` |
| `src/gametrend/matching/search.py` | `Hit` (id, name, URL path, player count), `parse_hits` (omni-search answer), `HttpSearcher` (one paced GET per query), `SearchError` |
| `src/gametrend/matching/titles.py` | `normalize_title`, `STOPWORDS`, `core_tokens`, `title_score` |
| `src/gametrend/matching/scoring.py` | `RobloxGame`, `Pair`, `DescriptionModel` (TF-IDF), `confidence`, `date_rule_passes`, `score_pairs`, `above_threshold` |
| `src/gametrend/matching/dataset_store.py` | `DatasetStore`: the read side of `MatchStore` over the archive dataset (`games.parquet`, `buckets_5m.parquet`), for `export --dataset`; missing values left out |
| `src/gametrend/matching/store.py` | MongoDB I/O: `MatchStore` (`latest_observed`: per platform, from `common.history.latest_observed_at`; `steam_games`, `roblox_games`, `replace_matches` in a transaction), `match_document`, `rebuild_ops` |
| `src/gametrend/matching/run.py` | `collect` (data time, candidates, searches, scoring), `run_matching` (rebuild), `Collected`, `RunReport`, `MatchingError` |
| `src/gametrend/matching/export.py` | bins, `stratified_sample`, CSV rows of pairs, sample and candidates, `write_export` |
| `src/gametrend/matching/evaluate.py` | `precision_table` per group and bin, `format_table`, `read_rows` |

## Tests

Commands: [RUNNING.md](../RUNNING.md#running-tests).

Unit tests in `tests/matching/`, no network and no MongoDB; fixtures `api_test/responses/roblox_search_response.json` (search hits), `roblox_games_response.json` (tracked Roblox games: description, created) and `steam_appdetails_response.json` (a Steam description).

- title normalisation, stopwords and title score on the recorded titles;
- data time, candidate rule (90-day edge, future and undated games);
- answer parsing (including the player count), the exact query, pacing, and every kind of failed call raising `SearchError`;
- TF-IDF similarity, absent `desc_score`, date rule, tracked and untracked pairs, the threshold of each group;
- `bv_matches` documents (`Long` ids, absent `desc_score`, `roblox_name`, `search_players` kept at 0 and absent without a valid count), rebuild operations, the transaction and the data-time reads against fakes of pymongo;
- a run with fakes: candidates split by search result, stored pairs, and every abort leaving `bv_matches` untouched;
- stratified sample (small bins whole, reproducible), export rows and files, refusal to overwrite;
- precision per bin and refusal of unlabelled or inconsistent rows; settings and their defaults;
- the dataset store: `games`-like documents without missing values, data time, a run's collection on the dataset, missing files.

Not covered: a run against the real mock and MongoDB (manual).

## Open questions

- Moving the candidate list to `tracked_games` and the run into the daily batch cycle, once the tracked set rebuild exists. Owner C.
