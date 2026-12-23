# Infrastructure

## Purpose

Everything needed to run the system locally with `docker compose up`: Kafka, Spark, MongoDB, HDFS, service containers, volumes and configuration. Not responsible for application logic.

## Owner

Package A, see [owners](../README.md#owners).

## Status

| module | status | notes |
|---|---|---|
| `docker-compose.yml` | in-progress | Kafka, MongoDB, HDFS and the Spark services `speed` and `batch` |
| Kafka (topics, retention) | in-progress | |
| MongoDB replica set + indexes | implemented | |
| bootstrap model load in `mongo-init` | implemented | |
| Spark (shared image, local mode) | implemented | |
| HDFS (name node, data node) for the Parquet master dataset | in-progress | |
| volumes (HDFS, checkpoints) | implemented | |
| `.env.example` / configuration | implemented | |

## Inputs

None.

## Outputs

Running services that implement the storage side of the contracts:

- Kafka topics from [kafka-topics.md](../contracts/kafka-topics.md#topic-settings), with the settings defined there.
- MongoDB database `gametrend` with the collections and indexes from [mongodb-collections.md](../contracts/mongodb-collections.md).
- HDFS with the directory of the [Parquet master dataset](../contracts/parquet-master.md).

## Design / rules

- Local, single-machine prototype, not a highly available deployment.
- Kafka is one KRaft broker. Setting any `KAFKA_*` variable makes the image skip its default config, so `docker-compose.yml` sets all of them.
- Kafka data lives in the named volume `gametrend_kafka-data`: it survives `restart`, `kill` and `down`, and only `down -v` deletes it. `CLUSTER_ID` is stored there, so it must not change.
- `kafka-init` runs on every `up -d`, not on `restart`. It keeps existing topics and their data, applies the contract's settings to them, and fails if a topic has a different partition count, which Kafka cannot lower.
- A service that needs the topics uses `depends_on` on `kafka-init` with `service_completed_successfully`: Compose then starts it after `kafka-init` and not at all if `kafka-init` fails. `service_healthy` on `kafka` is not enough.
- Nothing restarts a stopped service: there is no restart policy. Exceptions: `speed` and `batch` have `restart: on-failure:5`. `speed` fails fast on any MongoDB error and resumes from its checkpoint, so a short MongoDB outage during a long run or the demo heals itself instead of leaving the dashboard stale. Each attempt waits for pymongo's server selection timeout (30 s) plus the Spark start, so 5 attempts cover a few minutes; 5 failures in a row point to a real bug and show as `exited` in `docker compose ps`. `batch` logs failing steps and keeps cycling; it exits only when its SparkSession is unusable ([batch § Batch cycle](../batch/README.md#batch-cycle)).
- `batch` takes `BATCH_INTERVAL_S`, `BATCH_RETENTION_HOURS` and `ML_RETRAIN` from `.env` (Compose variable substitution, defaults in `docker-compose.yml`), so the demo can shorten them without editing the compose file.
- Kafka, MongoDB and the HDFS web UI listen on localhost only and have no authentication.

### MongoDB

- MongoDB 7 runs as a single-node replica set `rs0` (required for multi-document transactions: batch writes each hour of `game_metrics_hourly` in one transaction, see [batch](../batch/README.md#hourly-aggregates)). The member is named `mongodb:27017`: containers connect with `replicaSet=rs0`, processes on this computer with `directConnection=true`, because that name does not resolve there. The addresses are in `docker-compose.yml` (containers) and `.env.example` (`MONGO_URI`, this computer).
- Data and the replica set configuration live in the named volume `gametrend_mongo-data`.
- The `mongodb` healthcheck only checks that `mongod` answers. `mongo-init` waits for it, initiates `rs0` if it is not initiated yet, waits for PRIMARY (max 60 s), creates every index exactly as listed in the [MongoDB contract](../contracts/mongodb-collections.md), loads the bootstrap model, then exits. Applications create no indexes.
- Indexes of `model_coeffs` / `model_health` from before `source` was part of their keys are dropped by name before the contract's indexes are created (on a volume created earlier they would make a bootstrap and a retrained model with the same `trained_at` collide).
- Bootstrap model: `infra/models/bootstrap.json` (canonical Extended JSON, written by [ml](../ml/README.md#training-runs)), mounted read-only into `mongo-init` at `/models`. Its documents replace every `source = 'bootstrap'` document of `model_coeffs` and `model_health` in one transaction, so the database holds exactly the file's bootstrap documents; `retrain` documents are not touched. A missing file is logged and skipped (no bootstrap model yet: speed computes no trend score and no projection, as the contract's absence rules say). A file that does not parse, misses required fields or holds a `source` other than `bootstrap` fails `mongo-init`.
- `mongo-init` runs on every `up -d`, like `kafka-init`. It keeps the data and identical indexes, and fails if an index exists with other options than in the contract (`IndexOptionsConflict`).
- A service that uses MongoDB depends on `mongo-init` with `service_completed_successfully` (and on `kafka-init` the same way if it uses Kafka). `docker compose restart` does not rerun `mongo-init`; the node becomes PRIMARY again by itself within seconds.

### HDFS

- The [Parquet master dataset](../contracts/parquet-master.md) lives in HDFS, the distributed file system of Hadoop: a file is split into blocks, and each block is stored on several data nodes (its replicas), so the store grows by adding data nodes and survives the loss of a node. The name node keeps the namespace (directories, files, where each block is).
- Locally: one `namenode` and one `datanode`, both from the image `apache/hadoop:3.4.1`, configured through environment variables in `docker-compose.yml` (the image writes them into the Hadoop config files). Address `hdfs://namenode:8020` inside the compose network; web UI on `127.0.0.1:9870`.
- One data node, so replication 1 (`dfs.replication`, set for the servers in `docker-compose.yml` and for the Spark clients in `infra/spark/spark-defaults.conf`, because the client that writes a file decides its replication). This local setup is therefore not fault tolerant. On a cluster: 3 or more data nodes and replication 3 (both settings removed or set to 3), and a standby name node for high availability; no code changes, the jobs only see the `hdfs://` URL.
- Permissions are off (`dfs.permissions.enabled=false`): the Spark jobs write as `root`, the HDFS superuser is `hadoop`, and there are no users in this local deployment.
- The name node formats its volume on the first start (`ENSURE_NAMENODE_DIR`). Its healthcheck only checks that it answers: with data on the volume it stays in safe mode until the data node has reported its blocks, so the data node must not wait for the end of safe mode. The data node is healthy when it is live and the name node has left safe mode; `batch` depends on it with `service_healthy`, so it starts when HDFS accepts writes.
- PySpark ships the Hadoop client: the Spark image needs no extra jars for `hdfs://` paths.
- The raw collector archive can be copied into HDFS as well (`/gametrend/raw`, command in [RUNNING.md](../RUNNING.md#infrastructure)). The mock API, the backfill and the ml archive dataset read the local copy in `gametrend-data/`.

### Spark

- Local mode (`local[*]`), no cluster: each job (`speed`, `batch`) is its own container with driver and executors in one JVM.
- One shared image `gametrend-spark:dev` (`infra/spark/Dockerfile`): Python 3.11 and Java 17 on Debian bookworm, the locked dependencies from `pyproject.toml` / `uv.lock` (including the `spark` extra and the dev group, so pytest), and the Spark Kafka connector.
- The connector has the version of the installed pyspark, is downloaded with its dependencies when the image is built and placed in pyspark's jars directory (skipping libraries pyspark already ships). Jobs start without network and without `spark.jars.packages`.
- No MongoDB Spark connector: jobs write and read MongoDB with pymongo.
- The image holds only dependencies. `src/`, `tests/` and `pyproject.toml` are bind-mounted read-only and found through `PYTHONPATH`, so a code change needs a restart, and only a change of `uv.lock` or `infra/spark/` needs a rebuild.
- Spark defaults (UTC session time zone, shuffle partitions) are in `infra/spark/spark-defaults.conf`, not in job code.
- `speed` and `batch` are in the compose profile `spark`: a plain `up -d` starts only Kafka, MongoDB and HDFS.
- Tests marked `spark` run in this image, not on the host (no Java needed on the host).
- Containers do not load `.env`; their addresses and paths are set in `docker-compose.yml`. Only the `batch` variables named above are substituted from `.env` by Compose.

### Volumes

- Named volumes: `kafka-data`, `mongo-data`, `speed-checkpoint` (speed), `archive-checkpoint` (Parquet sink), `hdfs-name` (name node metadata) and `hdfs-data` (data node blocks, so the Parquet master dataset). Speed and the sink never share a checkpoint.
- The sink's checkpoint and the master dataset belong together: emptying one without the other makes the sink skip Kafka offsets (checkpoint kept) or write copies (master kept, see [parquet-master § Duplicates](../contracts/parquet-master.md#duplicates)). Reset both, or neither.
- Named volumes, not bind mounts into the repo: on Docker Desktop for Windows, bind mounts are slow with many small files and do not reliably keep the rename and locking behaviour that checkpoints and Parquet commits rely on. Parquet files are copied out of HDFS on demand (command in [RUNNING.md](../RUNNING.md#infrastructure)).
- `docker compose down -v` deletes every volume, including the Parquet master dataset, which the contract says is never deleted. Remove a single volume instead when only one store must be reset.

### Memory

- Every service has a `mem_limit` and the JVMs have a fixed heap (`KAFKA_HEAP_OPTS`, `SPARK_DRIVER_MEMORY`, MongoDB's WiredTiger cache), all set in `docker-compose.yml`. Together they stay within about 7.5 GB (HDFS: 512 MB per node, heap 384 MB), sized for Docker Desktop with 8 GB.

### Disk sizing

- Retention periods are defined in the contracts: [MongoDB](../contracts/mongodb-collections.md), [Kafka](../contracts/kafka-topics.md#topic-settings), [Parquet](../contracts/parquet-master.md#general).
- Event volume: about 3M events/day (about 1,640 Roblox games with a `game` event every minute, about 2.4M; Roblox `votes` about 470k; Steam about 80k). The proposal's estimate (0.5M events/day, 5-8 MB/day of Parquet) is too low and the Parquet size per day has to be measured again. MongoDB documents and indexes, checkpoints and Kafka retention come on top; measure total disk usage during the full-stack run and record it here.

## Code map

| path | what it contains |
|---|---|
| `docker-compose.yml` | the services: `kafka`, `kafka-init`, `mongodb`, `mongo-init`, `namenode`, `datanode`, `speed`, `batch` (profile `spark`), and the volumes |
| `infra/create-topics.sh` | creates the Kafka topics and applies their settings, run by `kafka-init` |
| `infra/init-mongo.js` | initiates `rs0`, waits for PRIMARY, drops the old model indexes, creates the contract's indexes and loads the bootstrap model, run by `mongo-init` |
| `infra/models/bootstrap.json` | the bootstrap model documents (committed), written by [ml](../ml/README.md#training-runs) |
| `infra/spark/Dockerfile` | the shared Spark image |
| `infra/spark/fetch_kafka_jars.py` | image build step: puts the Kafka connector and its dependencies into pyspark's jars |
| `infra/spark/spark-defaults.conf` | Spark defaults for every job, including the HDFS replication of the files Spark writes |
| `.dockerignore` | limits the build context to the files the Spark image needs |

## Tests

Manual, see [RUNNING.md](../RUNNING.md#infrastructure): the stack starts, the topics match the contract, `rs0` is PRIMARY with the contract's indexes, the bootstrap model is loaded, a second `up -d` keeps everything (and loads the same bootstrap documents again), and the Spark image loads the Kafka source without network. `fetch_kafka_jars.py` has no unit tests; building the image is its test (it fails when the connector is missing).

## Open questions

- Restart policy for long runs for the other services (`kafka` stays down after a crash or a Docker restart); `speed` and `batch` have one already. Owner A.
