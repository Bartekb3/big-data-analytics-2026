# Clone matching

## Purpose

Once a day, automatically find Roblox games that are possible counterparts ("clones") of new Steam hits and store them with a confidence score. Not responsible for choosing the Steam clone candidates (that is the tracked set in [batch](../batch/README.md)) or for displaying matches ([dashboard](../dashboard/README.md)).

## Owner

Package C, see [owners](../README.md#owners).

## Status

| module | status | notes |
|---|---|---|
| Roblox search (mock API) | planned | |
| title / description scoring | planned | |
| `bv_matches` rebuild | planned | |
| evaluation on a labelled sample | planned | |

## Inputs

- [`tracked_games`](../contracts/mongodb-collections.md#tracked_games) - Steam games with `is_clone_candidate = true`.
- [`games`](../contracts/mongodb-collections.md#games) - Steam `name`, `description` (`short_description`), `released` of the candidates; Roblox `description` and `created` of tracked search hits.
- Roblox search (`omni-search`), served by the [mock API](../mockapi/README.md) from the collector archive; the real API is the same request with another base URL. No other API is called.

## Outputs

- [`bv_matches`](../contracts/mongodb-collections.md#bv_matches).

## Design / rules

### Data source: the mock API

- Matching works on the recorded archive through the mock API, so no data is fetched again from Roblox or Steam.
- The search query is the Steam `name` from `games`, unchanged. The mock answers only queries identical to a recorded one (any other query gets an empty result), and the collector searched exactly this title: on the archive, `name` equals the searched title for all 172 candidates with `appdetails` (checked 2026-12-12).
- Coverage of the archive: 175 candidates, 146 of them searched (the other 29 became candidates after the last search run and get no hits), 40 hits per query, 3744 distinct Roblox games, 698 of them tracked.
- Search window: every query was last recorded on 10 Nov 2026 between 09:03 and 09:06 UTC, and the archive ends on 11 Nov 2026 at about 17:00 UTC. A run gets the results of all searched candidates only when the mock's replay time is within this window (start the mock for the run with `REPLAY_A0` inside it); later the mock answers `503 end`.
- A failed search call (any non-`200` answer, network error) aborts the run; the previous `bv_matches` stay unchanged.

### Tracked and untracked hits

- **Tracked hit**: a Roblox game present in `games` (polled by the producers). It has `description` and `created`; the hard rule applies: Roblox `created` must be after the Steam release date, otherwise the hit is dropped. Scored on title and description.
- **Untracked hit**: not in `games`. The search result carries the name and the player count, but an empty description and no creation date, so it is scored on the title alone and the date rule cannot be applied. Untracked hits have more false positives (an older Roblox game with a similar title passes).

### Scoring

- Titles are normalised: emoji, bracketed tags such as `[UPD 3]` and punctuation removed, lower case. A short stopword list (`simulator`, `legends`, ...) reduces the weight of generic words.
- `confidence = 0.5 * title_score + 0.5 * desc_score`.
  - `title_score`: fuzzy token-set ratio of the normalised titles (`rapidfuzz`, 0..1).
  - `desc_score`: TF-IDF cosine similarity (`scikit-learn`, 0..1) between the Steam `short_description` and the Roblox `description`; vocabulary/IDF fitted on the descriptions of the current candidates and their tracked hits.
  - If either description is empty (always for untracked hits), `confidence = title_score` and `desc_score` is absent.
- Pairs with `confidence` above one fixed threshold (configuration) are stored, together with `title_score` and `desc_score`.
- After a successful run, matches that are no longer produced are deleted.

### Schedule

Once a day, scheduled by [batch](../batch/README.md#daily). On the archive only runs inside the search window above produce matches.

### Evaluation

The team labels about 100 candidate pairs and reports precision and sample count separately for tracked and untracked hits, on the whole labelled sample (no tuning split); rejected candidates are inspected for missed matches.

## Code map

| path | what it contains |
|---|---|
| `src/gametrend/matching/` | not implemented yet |

## Tests

Commands: [RUNNING.md](../RUNNING.md#running-tests).

Use `api_test/responses/roblox_search_response.json` and `steam_appdetails_response.json` as fixtures.

## Open questions

- Value of the confidence threshold (after labelling). Owner C.
- Where the labelled sample and evaluation results are stored. Owner C.
- Until the [tracked set rebuild](../batch/README.md#tracked-set-rules) exists, `tracked_games` is empty, so the source of the candidate list for a run is open. Owner C.
