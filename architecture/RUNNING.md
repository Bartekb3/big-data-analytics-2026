# Running GameTrend Radar (developer guide)

How to set up, start and test the project **in its current state of implementation** (kept current by [AGENTS.md](../AGENTS.md) rule 10). If something here does not work, fix the file or report it.

## What works now

| area | can be run? | how |
|---|---|---|
| API investigation | yes | `python api_test/api_test.py` (standard library only, calls the real APIs, writes `api_test/responses/`) |
| Kafka, MongoDB | yes | see [Infrastructure](#infrastructure) |
| Spark image (`speed`, `batch` services) | image, `spark` tests, speed and batch jobs yes | see [Spark](#spark) |
| speed | yes (in Docker, profile `spark`) | see [Running each area](#running-each-area) |
| batch (sink, hourly aggregates, retention) | yes (in Docker, profile `spark`); tracked set not yet | see [Running each area](#running-each-area) |
| mock API | yes | see [Running each area](#running-each-area) (no Docker image yet) |
| ml archive dataset and EDA notebooks | yes (on this computer) | see [Running each area](#running-each-area) |
| ml bootstrap training, daily retraining | yes (bootstrap in the Spark image; retraining as a step of batch) | see [Running each area](#running-each-area) |
| matching (run, labelling export, evaluation) | yes (on this computer, by hand; not scheduled in batch yet) | see [Running each area](#running-each-area) |
| dashboard | yes (on this computer; no Compose service yet) | see [Running each area](#running-each-area) |
| demo: fast backfill up to T0 | not run on the archive yet (unit tests only) | see [Running each area](#running-each-area) |
| other areas | not yet | see the [index](README.md) |

## Prerequisites

- Python 3.11
- [uv](https://docs.astral.sh/uv/) (Python dependency and environment manager)
- Docker Desktop with Docker Compose v2 or newer, tested with 5.6.1 (for Kafka, Spark, MongoDB), with about 8 GB of memory for Docker
- No Java on this computer: Spark and the `spark`-marked tests run in the Spark container

## Setup

```
uv sync                       # create .venv and install dependencies, with pandas, pyarrow, rapidfuzz and scikit-learn for tests and matching (without pyspark, which only the Spark image installs)
uv sync --extra eda           # instead, for the ml archive dataset and the EDA notebooks: adds matplotlib, seaborn and jupyter
uv sync --extra dashboard     # instead, for the dashboard: adds streamlit and plotly
cp .env.example .env          # local configuration (never commit .env)
```

`.env` is not loaded automatically: pass it to the command, e.g. `uv run --env-file .env python -m gametrend.mockapi serve`.

## Infrastructure

`docker-compose.yml` is owned by [infra](infra/README.md). A plain `up` starts Kafka, MongoDB and HDFS; the Spark services need the `spark` profile (see [Spark](#spark)).

Start (bash / zsh):

```
docker compose up -d && docker compose wait kafka-init mongo-init    # exit code 0 = ready
```

Start (PowerShell 5.1, which has no `&&`): run the two lines one after the other and check that the second ends with exit code 0.

```
docker compose up -d
docker compose wait kafka-init mongo-init
```

Do not replace this with `up -d --wait`: it does not wait for the `*-init` services, and `wait` without a preceding `up` returns 0 for an init that never started.

Stop:

```
docker compose --profile spark down                 # stop everything, keep the data
docker volume rm gametrend_kafka-data               # after down: reset only Kafka (likewise gametrend_mongo-data, ...)
docker compose --profile spark down -v              # stop and DELETE ALL data: Kafka, MongoDB, checkpoints and HDFS (the Parquet master dataset)
```

| service | address | purpose |
|---|---|---|
| `kafka` | `127.0.0.1:9094` from this computer, `kafka:9092` from other containers | the broker |
| `kafka-init` | none | creates the topics, then exits; `Exited (0)` is its normal state |
| `mongodb` | `mongodb://127.0.0.1:27017/?directConnection=true` from this computer (`MONGO_URI` in `.env.example`), `mongodb://mongodb:27017/?replicaSet=rs0` from other containers | MongoDB, replica set `rs0`, database `gametrend` |
| `mongo-init` | none | initiates `rs0`, creates the indexes and loads the bootstrap model, then exits; `Exited (0)` is its normal state |
| `namenode` | `hdfs://namenode:8020` from other containers, web UI `http://127.0.0.1:9870` | HDFS name node |
| `datanode` | none | HDFS data node; healthy when HDFS accepts writes |
| `speed` | Spark UI `http://127.0.0.1:4040` | speed job (profile `spark`) |
| `batch` | Spark UI `http://127.0.0.1:4041` | batch jobs (profile `spark`) |

Check that the topics match the [contract](contracts/kafka-topics.md#topic-settings):

```
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic roblox.snapshots
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic steam.players
```

Check MongoDB: the first command prints `PRIMARY`; the log of `mongo-init` lists the indexes of every collection, to compare with the [contract](contracts/mongodb-collections.md), and ends with `bootstrap model loaded: 3 model_coeffs, 2 model_health` (or `no /models/bootstrap.json` when the file does not exist yet); the last command lists the loaded models.

```
docker compose exec mongodb mongosh --quiet --eval "rs.status().members[0].stateStr"
docker compose logs mongo-init
docker compose exec mongodb mongosh gametrend --quiet --eval "db.model_coeffs.find({}, {model:1, platform:1, source:1, trained_at:1, r2:1, rmse:1, n_eval:1}).toArray()"
```

`mongo-init` runs again on `up -d` only when its container changes. To load a new `infra/models/bootstrap.json` into a running stack: `docker compose up -d --force-recreate mongo-init`, then `docker compose wait mongo-init`.

### Spark

```
docker compose --profile spark build      # build gametrend-spark:dev; again after a change of uv.lock or infra/spark/
docker compose --profile spark up -d speed   # start the speed job only
docker compose --profile spark up -d      # start speed and batch
docker stats --no-stream                  # memory per service, against the limits in docker-compose.yml
```

A code change in `src/` needs only a restart of the service (`docker compose restart speed`), not a rebuild.

Check that the Kafka connector is in the image and needs no network. The expected error is about the missing `kafka.bootstrap.servers` option; `Failed to find data source: kafka` means the connector is missing.

```
docker run --rm --network none gametrend-spark:dev python -c "from pyspark.sql import SparkSession; SparkSession.builder.getOrCreate().read.format('kafka').load()"
```

Check HDFS: the first command lists one live data node, the second the master dataset and its size.

```
docker compose exec namenode hdfs dfsadmin -report
docker compose exec namenode hdfs dfs -du -s -h /gametrend/master
```

Copy the Parquet master dataset to `export/master` (ignored by git), e.g. for the report or the EDA notebook. Works in bash and PowerShell:

```
docker run --rm --network gametrend_default -v "${PWD}/export:/out" apache/hadoop:3.4.1 hdfs dfs -fs hdfs://namenode:8020 -get /gametrend/master /out/
```

Copy the raw collector archive into HDFS (`/gametrend/raw`, about 3.4 GB, a few minutes; `-f` overwrites an earlier copy):

```
docker run --rm --network gametrend_default -v "${PWD}/gametrend-data/raw:/raw:ro" apache/hadoop:3.4.1 hdfs dfs -fs hdfs://namenode:8020 -D dfs.replication=1 -put -f /raw /gametrend/
```

Reset only the master dataset (with the sink checkpoint, see [infra § Volumes](infra/README.md#volumes)): `docker compose --profile spark rm -sf batch`, `docker compose exec namenode hdfs dfs -rm -r -skipTrash /gametrend/master`, then `docker volume rm gametrend_archive-checkpoint`.

## Running each area

| area | command | needs |
|---|---|---|
| ingestion | `uv run --env-file .env python -m gametrend.ingestion run` (options `--mode mock\|real`, `--mock-url`, `--kafka`, `--speed`, `--dry-run`; defaults from `.env`) | Kafka; mock mode: a running mock; real mode: the collector's ID list file (`INGEST_IDS_FILE`, see `.env.example`; for the archive in this repo `gametrend-data/state/ids.json`) |
| speed | `docker compose --profile spark up -d speed`, log: `docker compose logs -f speed` | Kafka, MongoDB, Spark image; events in Kafka (ingestion) |
| batch | `docker compose --profile spark up -d batch`, log: `docker compose logs -f batch` | Kafka, MongoDB, HDFS, Spark image; events in Kafka (ingestion) |
| matching | `uv run python -m gametrend.matching run` (options `--threshold-tracked`, `--threshold-untracked`); labelling files: `... export` (options `--out`, default `export/matching`; `--force`; `--dataset gametrend-data/derived` to read the archive dataset instead of MongoDB); precision: `... evaluate docs/M3/matching/sample.csv`; `run` and `export` without `--dataset` need `MONGO_URI`; both take `--api-url` | `run`: MongoDB with `games` and `game_metrics` (ingestion and speed on the mock); `export --dataset`: the [ml archive dataset](#running-each-area); both: the mock API with its replay time in the search window |
| ml archive dataset | `uv run --extra eda python -m gametrend.ml.build_dataset` (options `--raw`, default `gametrend-data/raw`; `--out`, default `gametrend-data/derived`; `--window-hours`, default 6) | a collector archive |
| EDA notebook (short) | `uv run --extra eda jupyter nbconvert --to notebook --execute --inplace --ExecutePreprocessor.timeout=600 notebooks/eda_simple.ipynb` | the ml archive dataset |
| EDA notebook (detailed) | open `notebooks/eda_detailed.ipynb` with `uv run --extra eda jupyter notebook`; its results are stored in the file, a rerun needs the Parquet master dataset in `~/gametrend-data/master` | the Parquet master dataset |
| ml bootstrap training | `docker compose run --rm --no-deps -v "${PWD}/gametrend-data/derived:/app/gametrend-data/derived:ro" -v "${PWD}/infra/models:/app/infra/models" batch python -m gametrend.ml.bootstrap` (options `--data`, default `gametrend-data/derived`; `--out`, default `infra/models/bootstrap.json`) | Spark image, the ml archive dataset |
| ml daily retraining | a step of `batch` (see below) | batch running, at least 3 complete days in `game_metrics_hourly` |
| dashboard | `uv run --extra dashboard streamlit run src/gametrend/dashboard/app.py`, then http://localhost:8501; needs `MONGO_URI` | MongoDB with data (ingestion and speed on the mock; `bv_matches` from matching, models from `mongo-init` / batch) |
| demo: fast backfill | `uv run python -m gametrend.demo backfill` (options `--raw`, default `gametrend-data/raw`; `--until` a full UTC hour, e.g. `2026-11-08T19:00:00Z`, or `--days`, default 3: T0 = first archive hour + days; `--window-hours`, default 1); needs `MONGO_URI` | MongoDB after a reset (`docker compose down -v`, then `docker compose up -d`: empty collections, bootstrap models loaded), a collector archive |
| mockapi | `uv run python -m gametrend.mockapi serve --data-dir <collector data dir>` | a collector archive |
| mockapi reference client | `uv run python -m gametrend.mockapi check --base-url http://127.0.0.1:8080 --duration 300 --data-dir <collector data dir>` | a running mock |

speed: one log line per micro-batch ([speed § Micro-batch log](speed/README.md#micro-batch-log)). Optional variable `SPEED_MAX_OFFSETS_PER_TRIGGER` (set under `speed` in `docker-compose.yml`; default in [speed](speed/README.md#reading-kafka)). To process Kafka again from the start, remove the speed container and its checkpoint: `docker compose --profile spark rm -sf speed`, then `docker volume rm gametrend_speed-checkpoint` (a stopped container still holds the volume); the guarded upserts keep the existing MongoDB data correct.

batch: one cycle every `BATCH_INTERVAL_S` seconds (sink, then hourly aggregates and the retention sweep, then the model retraining check), three log lines per cycle (`sink: ...`, `hourly: ...`, `retrain: ...`; two with `ML_RETRAIN=off`); a failing step logs an ERROR in every cycle with how long it has been failing ([batch § Batch cycle](batch/README.md#batch-cycle)). Set in `.env` (Compose reads it for this service; restart with `docker compose --profile spark up -d batch` after a change):

- `BATCH_INTERVAL_S` (default 3600): for an accelerated replay about 3600 / `REPLAY_SPEED`, e.g. 60 at speed 60;
- `BATCH_RETENTION_HOURS` (default 336 = 14 days): e.g. 48 for the demo; below 25 the service refuses to start;
- `ML_RETRAIN` (default `on`): `off` skips the daily model retraining step.

`BATCH_MAX_OFFSETS_PER_TRIGGER` and `BATCH_RECOMPUTE_HOURS` keep their defaults ([batch](batch/README.md)); to change them, add them under `batch` in `docker-compose.yml`. To recompute every hourly aggregate from Parquet: `docker compose exec mongodb mongosh gametrend --quiet --eval "db.game_metrics_hourly.deleteMany({})"`; the next cycle starts again from the earliest event. To archive Kafka again from the start, remove the batch container and its checkpoint: `docker compose --profile spark rm -sf batch`, then `docker volume rm gametrend_archive-checkpoint`; the master dataset then holds copies, which readers drop ([parquet-master § Duplicates](contracts/parquet-master.md#duplicates)).

ml bootstrap training: works in bash and PowerShell; logs one quality line per model and platform (`r2(log)`, `rmse`, the three MAE), then `written infra/models/bootstrap.json`. Any check that fails (no manifest, an incomplete day, a model that cannot be fitted) is an `ERROR` and keeps the old file. Commit the new file, then load it as in [Infrastructure](#infrastructure). Days and thresholds: `src/gametrend/ml/config.py`, rules in [ml § Training runs](ml/README.md#training-runs).

ml daily retraining: a step of every batch cycle, one log line `retrain: E=... trained ... / waiting ... / up to date`; a model that cannot be trained yet logs one `WARNING` per evaluation day. Switch it off with `ML_RETRAIN=off` in `.env` (e.g. for the demo), then `docker compose --profile spark up -d batch`.

matching: there is no `.env` loading here either, so set `MONGO_URI` first (PowerShell: `$env:MONGO_URI="mongodb://127.0.0.1:27017/?directConnection=true"`). Optional variables: `MATCHING_API_URL` (default `http://127.0.0.1:8080`, the mock), `MATCHING_THRESHOLD_TRACKED`, `MATCHING_THRESHOLD_UNTRACKED` (defaults in `src/gametrend/matching/config.py`). The labelling export needs no MongoDB: with the mock started as below, `uv run python -m gametrend.matching export --dataset gametrend-data/derived` (no `MONGO_URI`). Start the mock inside the [search window](matching/README.md#data-source-the-mock-api), e.g. `uv run python -m gametrend.mockapi serve --data-dir ./gametrend-data --a0 2026-11-10T09:10:00Z`. If MongoDB has no data yet, run ingestion and speed against that mock first, until `games` and `game_metrics` are filled (about 10-15 min). `run` and `export` take about 3 min (one search per second) and log one line: data time, candidates with hits and with an empty result, pairs, stored and deleted matches. An aborted run logs an `ERROR` and leaves `bv_matches` unchanged; on an archived error of the mock (`HTTP 429` / `5xx`) run again, or restart the mock with `--errors off`. Check: `docker compose exec mongodb mongosh gametrend --quiet --eval "db.bv_matches.countDocuments()"`. `export` refuses existing files without `--force`; copy the `sample.csv` to `docs/M3/matching/`, fill its `label` column (1/0), then run `evaluate` on it. Rules: [matching](matching/README.md).

demo (start at T0, accelerated): step by step in [demo/DEMO.md](demo/DEMO.md); rules in [demo](demo/README.md#design--rules).

dashboard: no `.env` loading, so set `MONGO_URI` first, as for matching. Without data the views show unavailable values. Views refresh every 60 s; the data time at the top of **Health** must move forward. Rules: [dashboard](dashboard/README.md).

ml archive dataset: one log line per UTC day of the archive, then the totals; the manifest and the files are described in [ml § Archive dataset](ml/README.md#archive-dataset). Run it again only when the archive or the builder changes. EDA notebook: reads only that directory and refuses it without `manifest.json`; it overwrites the figures in `docs/M3/figures/` (PDF, plus `stats.tex`); commit it with its outputs.

`serve` options (each also an environment variable, see `.env.example`): `--port` (8080), `--a0` (replay start, default the archive start), `--start` (wall-clock instant of `--a0`, default now; pass the same pair to continue after a restart), `--speed` (1), `--errors replay|off`, `--inject <p>`. `check` without `--data-dir` only measures gaps and leads; with it, it also compares every answer with the archive. Behaviour: [mockapi](mockapi/README.md#using-the-mock-from-a-producer).

## Running tests

Rules for tests (no network, no Docker, fixtures, markers) are in [AGENTS.md § Testing](../AGENTS.md#testing).

```
uv run pytest                          # all tests
uv run pytest tests/<area>             # one area
uv run pytest -m "not spark"           # skip tests that start a local SparkSession
```

`mongo`-marked tests need a real MongoDB and skip themselves without `MONGO_URI` (so the commands above skip them). Run them in the Spark container against the compose MongoDB, or from this computer:

```
docker compose up -d; docker compose wait mongo-init
docker compose run --rm --no-deps speed pytest -m mongo
$env:MONGO_URI="mongodb://127.0.0.1:27017/?directConnection=true"; uv run pytest -m mongo    # PowerShell, from this computer
```

`uv run pytest` alone also collects the `spark`-marked tests, which fail on this computer without Java: use `-m "not spark"` here and run those tests in the Spark container (it uses the current `src/` and `tests/`; build the image first, see [Spark](#spark)):

```
docker compose run --rm --no-deps speed pytest -m spark
```

The `batch` service has the same image and mounts, so `docker compose run --rm --no-deps batch pytest -m spark tests/batch` runs only the batch tests (likewise `tests/ml` for the ml training tests).

`kafka`-marked tests need a real Kafka broker and skip themselves without `KAFKA_BOOTSTRAP`; they create and delete their own topics:

```
docker compose up -d; docker compose wait kafka-init
$env:KAFKA_BOOTSTRAP="127.0.0.1:9094"; uv run pytest -m kafka    # PowerShell, from this computer
```

`hdfs`-marked tests need HDFS and the Spark image, and skip themselves without `HDFS_URL`; they write under a temporary HDFS directory and delete it:

```
docker compose up -d; docker compose wait kafka-init mongo-init
docker compose --profile spark run --rm -e HDFS_URL=hdfs://namenode:8020 batch pytest -m hdfs
```

`live`-marked tests call the real Roblox and Steam APIs (network needed) and never run by default; run them by hand, about 20 s:

```
uv run pytest -m live tests/ingestion tests/collector
```


## Troubleshooting

| what you see | cause | what to do |
|---|---|---|
| a client in a container hangs, then `TimeoutException`; log: `Connection to node 1 (/127.0.0.1:9094)` | it used the address meant for this computer, and the broker sent it `127.0.0.1:9094` | use `kafka:9092` in containers |
| `Connect to ipv6#[::1]:9094 failed`, in some runs, though the records arrive | the client on this computer uses `localhost`, which can resolve to IPv6, where the port is not published | use `127.0.0.1:9094` |
| `produce()` raises nothing, the delivery callback gets `UNKNOWN_TOPIC_OR_PART` after 30 s | the topic does not exist (a typo, or `kafka-init` has not finished) | fix the name, or wait for `kafka-init` |
| `kafka-init` exits with 1: `exists with a partition count other than` | a topic was created by hand or the contract changed; Kafka cannot lower the partition count | `docker compose down`, then `docker volume rm gametrend_kafka-data` deletes all Kafka data; the next start recreates the topics |
| `kafka` exits with 1: `Invalid cluster.id` | `CLUSTER_ID` differs from the one stored in the volume | restore the old value, or delete `gametrend_kafka-data` as above |
| `speed` is `exited` in `docker compose ps` | it failed 5 times in a row (restart policy `on-failure:5`), e.g. MongoDB or Kafka down for minutes, or a bug | read `docker compose logs speed`, fix the cause, `docker compose --profile spark up -d speed`; it resumes from its checkpoint |
| `batch` is `exited` in `docker compose ps` | its SparkSession died 5 times in a row (step failures alone do not stop it) | read `docker compose logs batch`, fix the cause, `docker compose --profile spark up -d batch`; it resumes from its checkpoint and MongoDB |
| `ERROR ... hourly aggregates failed N cycle(s) in a row` in the batch log | one hour cannot be computed (e.g. a value the metric functions reject); aggregates stand still at that hour, the sink keeps archiving | read the traceback of the first failing cycle, fix the cause; the next cycle continues from the last written hour |
| `kept_without_hourly=...` in the batch log | 5-minute documents older than the cutoff whose game has no hourly document for that hour (e.g. events lost in Kafka before the sink read them); they are kept on purpose | nothing; see [batch § Retention sweep](batch/README.md#retention-sweep) |
| many `rejected (older or already written)` in the speed log after a restart | the repeated micro-batch meets documents speed already wrote | nothing, this is normal ([speed § Recovery](speed/README.md#recovery)) |
| `mongo-init` exits with 1: `IndexOptionsConflict` or `IndexKeySpecsConflict` | an index was created by hand or the contract changed | drop that index with `mongosh`, or `docker compose down`, then `docker volume rm gametrend_mongo-data` |
| a client on this computer: `ServerSelectionTimeoutError` mentioning `mongodb:27017` | it connected with `replicaSet=rs0` and was sent the member name, which resolves only inside Docker | use `MONGO_URI` from `.env.example` (`directConnection=true`) |
| `Failed to find data source: kafka` in a Spark container | the image was built without the connector or is outdated | `docker compose --profile spark build` |
| the Spark image build fails at `uv sync --frozen` | `uv.lock` does not match `pyproject.toml` | `uv lock`, then build again |
| `ports are not available` for 9094 | another program uses the port | stop that program |
| `WARN ... STALE_BROKER_EPOCH`, once during startup | the broker registers several times during startup | nothing, it is unfenced milliseconds later |
| `WARNING: Due to limitations in metric names` when creating a topic | the topic name has a `.` | nothing, it concerns only names that differ by `.` and `_` |
