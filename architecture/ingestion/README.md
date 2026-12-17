# Ingestion

## Purpose

Poll the Roblox and Steam APIs (or the [mock API](../mockapi/README.md) that replays them) for the games in the tracked set and publish validated events to Kafka. Not responsible for deciding which games are tracked (that is [batch](../batch/README.md)) or for any metric computation.

## Owner

Package A, see [owners](../README.md#owners).

## Status

| module | status | notes |
|---|---|---|
| producers service (Roblox job group) | implemented | |
| producers service (Steam job group) | implemented | |
| shared HTTP client (rate limiter, back-off) | implemented | |
| mock API mode (see [Mock and real APIs](#mock-and-real-apis)) | implemented | used for development, tests and the demo |
| real API mode (see [Mock and real APIs](#mock-and-real-apis)) | implemented | IDs from the collector's ID list until `tracked_games` exists; checked by the `live` test |
| `ingest_stats` counters | planned | counted and logged every minute; not written to MongoDB yet |

## Inputs

- Roblox and Steam public APIs (external), see [API sources and cadence](#api-sources-and-cadence), or the [mock API](../mockapi/README.md#using-the-mock-from-a-producer), which serves them from the recorded archive. The mock is the default during development.
- [`tracked_games`](../contracts/mongodb-collections.md#tracked_games) - which IDs to poll and at which `poll_minutes`. Until batch builds it: the mock's [`/_mock/ids`](../mockapi/README.md#_mockids) in mock mode, the collector's [ID list](../collector/README.md#id-list-stateidsjson) file (`INGEST_IDS_FILE`) in real mode.

## Outputs

- [`roblox.snapshots`](../contracts/kafka-topics.md#robloxsnapshots) - `game`, `votes`, `sort`, `meta` events.
- [`steam.players`](../contracts/kafka-topics.md#steamplayers) - `players`, `meta` events.
- [`ingest_stats`](../contracts/mongodb-collections.md#ingest_stats) - counters of sent, dropped and failed records.

## Design / rules

- One `producers` service with a Roblox and a Steam job group.
- Shared rate limiter per API group, with the measured intervals from [collector § Pacing](../collector/README.md#pacing-and-back-off) (not per URL host: the mock is one host). It stays on with the mock.
- Exponential back-off with jitter on HTTP 429 and 5xx, capped as in [Mock and real APIs](#mock-and-real-apis).
- Every stream source (Roblox games, Roblox votes, Steam players) gets a request at least every 15 s: see the [polling plan](../mockapi/README.md#polling-plan-meets-the-course-rule-a-request-to-every-stream-source-at-least-every-15-s), which applies to both modes.
- Start each request on schedule, without waiting for the previous answer of that source; HTTP timeout 10 s.
- A repeated observation sends no event and is not counted in `ingest_stats`.
- A `meta` event is sent when a game is first seen or a fingerprint of its metadata fields changes. The fingerprints are kept in memory, so after a restart every game's metadata is sent once more (harmless: `games` writes are guarded by the observation time).
- At most 50 IDs per Roblox batch call.
- A Roblox `/v1/games` item with `id` 0 is dropped and counted: it is the placeholder for a game Roblox cannot return (`[TITLE UNAVAILABLE]`, `created` and `updated` in year 1), not a game, and its year-1 dates stopped the batch sink (pandas timestamps start in 1677).
- Kafka client: `partitioner=murmur2_random`. The default of `confluent-kafka` sends a key to a different partition than the Java tools do, which would split one game across partitions.
- A failed send shows only in the delivery callback: `produce()` raises nothing, and an unknown topic is reported after 30 s. Failed records are counted from there.
- The producers start after `kafka-init`: [infra § Design](../infra/README.md#design--rules).

### Mock and real APIs

One code path. Only these differ:

| what | mock | real APIs |
|---|---|---|
| base URLs (one setting per API group) | all the mock's URL | the real hosts |
| event `ts` | `_mock.observed_at` of the unit | request time, from an injected clock |
| future `ts` | an event whose `ts` is later than the `X-Mock-Time` of its answer is dropped and counted (the mock check's criterion; needed by "now" in [conventions § Time](../contracts/conventions.md#time)); a dropped observation is not remembered as a repeat | cannot happen (`ts` is the request time) |
| IDs | `/_mock/ids` until `tracked_games` exists | the collector's [ID list](../collector/README.md#id-list-stateidsjson) file (`INGEST_IDS_FILE`, read every 60 s) until `tracked_games` exists |
| back-off cap | 10 s (the mock's errors end with its clock, so waiting longer only breaks the 15 s rule) | 120 s |

Everything else is the same: parsing, validation, rate limiter, polling plan, repeat check (it never fires on the real APIs, because `ts` is always new). The Kafka record timestamp is left unset in both modes.

### API sources and cadence

| event | API endpoint (API field -> event field) | cadence |
|---|---|---|
| Roblox `game` | `games.roblox.com/v1/games` (`playing`, `visits`, `favoritedCount` -> `favorites`, `updated`) | [polling plan](../mockapi/README.md#polling-plan-meets-the-course-rule-a-request-to-every-stream-source-at-least-every-15-s); `poll_minutes` of the game (from `tracked_games`) is the slowest allowed |
| Roblox `votes` | `games.roblox.com/v1/games/votes` (`upVotes` -> `up`, `downVotes` -> `down`) | polling plan, its own 50-ID loop |
| Roblox `sort` | `explore-api/v1/get-sorts`, 3 countries, each entry of `sorts[]` with `contentType` `Games` (`sortId` -> `sort`, position in its `games[]` -> `rank`, `playerCount` -> `playing`) | every 15 min |
| Roblox `meta` | `games.roblox.com/v1/games` (`name`, `genre_l1`, `genre_l2`, `created`, `description`) | only when the metadata changes |
| Steam `players` | `ISteamUserStats/GetNumberOfCurrentPlayers` (`player_count` -> `players`) | polling plan; `poll_minutes` of the game is the slowest allowed |
| Steam `meta` | `store.steampowered.com/api/appdetails` (`name`, `genres[].description` -> `genres`, `release_date.date` -> `released`, `short_description`) | when a game is first seen or its metadata changes |

Steam `release_date.date` comes as e.g. `"Feb 26, 2025"` and must be converted to `YYYY-MM-DD`.

## Code map

| path | what it contains |
|---|---|
| `src/gametrend/ingestion/config.py` | endpoints, API groups, pacing, polling plan, back-off caps, `Settings` and `settings_from_env` (`INGEST_*`, `KAFKA_BOOTSTRAP`) |
| `src/gametrend/ingestion/clock.py` | injected clock (only place reading the wall clock) |
| `src/gametrend/ingestion/http.py` | rate limiter per API group, back-off delays, answer classification, `HttpClient` |
| `src/gametrend/ingestion/events.py` | pure parsing: API response -> observations with candidate events, per endpoint |
| `src/gametrend/ingestion/validate.py` | producer-only check: events later than the mock's `X-Mock-Time` |
| `src/gametrend/ingestion/state.py` | repeat filter, metadata change tracker |
| `src/gametrend/ingestion/schedule.py` | request spacing of the polling plan, round-robin rounds over the IDs |
| `src/gametrend/ingestion/stats.py` | counters per feed, logged every minute |
| `src/gametrend/ingestion/sink.py` | `KafkaSink` (key, partitioner, delivery callback), `PrintSink` (`--dry-run`) |
| `src/gametrend/ingestion/runner.py` | `Producers`: ID refresh (mock `/_mock/ids` or the collector's ID list), stream loops, sorts cycle, appdetails, emit and count |
| `src/gametrend/ingestion/cli.py` | `run` command, signals, shutdown |

## Tests

Commands: [RUNNING.md](../RUNNING.md#running-tests).

Parsing and validation are tested against `api_test/responses/*.json`, which holds a recorded response of every endpoint, and against the same responses from the mock (with `_mock`). The contract check itself is shared with speed and lives in [common](../common/README.md) (`gametrend.common.kafka_contract`), with its tests. Ingestion's tests and speed's tests both check the events built from the recorded payloads against it.

Unit tests (`tests/ingestion/`, no network) cover parsing of every endpoint in both modes (fixtures and mock answers, missing values left out, Roblox placeholder items, Steam `result: 42`, Steam dates), the HTTP client (base URLs per mode, answer classification), the rate limiter and back-off with a fake clock (the mock does not react to load, so it cannot show them), the repeat filter, metadata change detection, the polling plan and rounds, the `X-Mock-Time` check, and the producers' loops against a fake client and sink: events and counters per feed, errors and back-off, failed deliveries, end of the archive, the sorts cycle with tokens and retries, appdetails retries, and the ID refresh in both modes.

Development, verification and the demo run against the mock. Two tests go beyond fakes: `test_live_ingestion.py` (marker `live`, run manually) runs the producers in real mode against the real APIs, one request per feed, and checks every event against the contract; `test_kafka_sink.py` (marker `kafka`) sends events built from the recorded payloads through the real Kafka sink to temporary topics and reads them back (count, contract, key, one partition per game, no failed delivery).

## Open questions

- How `sort` games outside the tracked set are handled (they are the input for the next tracked-set rebuild). Owner A with C.
- Retention of `ingest_stats`. Owner A.
