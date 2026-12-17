# Demo: step by step

From an empty Docker to a running accelerated demo, PowerShell, in the repo root. Not yet run end to end. Why it works this way: [demo](README.md); every command and option: [RUNNING.md](../RUNNING.md).

Two variants: **A** from zero (reset, backfill, start), **B** the backfill is already done (only start). In both, N = replay speed (here 60).

## A. From zero

1. `docker compose --profile spark down -v` - removes all containers and DELETES all data (Kafka, MongoDB, checkpoints, HDFS with the Parquet master dataset).
2. `docker compose --profile spark build` - builds the Spark image; only the first time or after a change of `uv.lock` / `infra/spark/`.
3. `docker compose up -d` - starts Kafka, MongoDB and HDFS (not speed and batch).
4. `docker compose wait kafka-init mongo-init` - waits for the topics, the replica set, the indexes and the bootstrap model; both must print `0`.
5. `$env:MONGO_URI="mongodb://127.0.0.1:27017/?directConnection=true"` - MongoDB address for the commands run on this computer (this terminal only).
6. `uv run python -m gametrend.demo backfill` - fills MongoDB from the archive up to T0 (default: archive start + 3 days); its last line gives `REPLAY_A0`.
7. Continue with [Start the demo](#start-the-demo).

## B. Backfill already done

1. `docker compose up -d` - starts Kafka, MongoDB and HDFS again with the kept data (only if they are stopped).
2. `docker compose wait kafka-init mongo-init` - both must print `0`.
3. Continue with [Start the demo](#start-the-demo). `REPLAY_A0` is the value from the last line of the backfill (with the default `--days 3`: `2026-11-08T19:15:00Z`).

If the demo has already run on this data, keep `REPLAY_A0` and `REPLAY_START` from that run, or start over with variant A.

## Start the demo

1. Set in `.env`: `REPLAY_A0=<value from the backfill>`, `REPLAY_START=` (empty: the moment the mock starts; to resume a stopped demo, set it to the time printed by that first start), `REPLAY_SPEED=60`, `INGEST_SPEED=60`, `BATCH_INTERVAL_S=60`, `BATCH_RETENTION_HOURS=48`, `ML_RETRAIN=off` - one speed for the mock, ingestion and batch; the model stays the bootstrap one.
2. Terminal 1: `uv run --env-file .env python -m gametrend.mockapi serve --data-dir ./gametrend-data` - the mock API replays the archive from `REPLAY_A0`, N times faster.
3. Terminal 2: `uv run --env-file .env python -m gametrend.ingestion run` - polls the mock and sends events to Kafka.
4. `docker compose --profile spark up -d speed batch` - starts the speed and batch layers (they read Kafka and write MongoDB).
5. `docker compose logs -f speed` (or `batch`) - one line per micro-batch / cycle; Ctrl+C ends only the log.
6. Terminal 3: `$env:MONGO_URI="mongodb://127.0.0.1:27017/?directConnection=true"`, then `uv run --extra dashboard streamlit run src/gametrend/dashboard/app.py` - the dashboard at http://localhost:8501; the data time on **Health** must move forward.
7. Optional, when the data time on **Health** is past 10 Nov 09:06 UTC: `uv run python -m gametrend.matching run` (with `MONGO_URI` set) - fills the Roblox-Steam matches (about 3 min).

## Stop

- `docker compose --profile spark down` - stops everything and keeps the data (resume with variant B); Ctrl+C ends the mock, ingestion and the dashboard.
- docker compose --profile spark down -v
