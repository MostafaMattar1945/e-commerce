# Project Progress

## Phase 0 — Preflight and Git/GitHub
- **Status:** Done
- **Environment:** Windows 11 Pro (10.0.22000), PowerShell 5.1, 47.45 GB free on C:, 15.88 GB RAM.
- **Tools:** `git` (user-level install), `python` (3.12), `tar` present; `java` missing (will install portable JDK 21 in Phase 1).
- **Network:** `github.com`, `archive.apache.org`, `api.adoptium.net`, `pypi.org`, `repo1.maven.org` all reachable (200). `dev.mysql.com` returned 403 on HEAD (will verify direct ZIP download or use MariaDB ZIP fallback in Phase 1).
- **Workspace:** `C:\Users\MattHenderson\.gemini\antigravity\scratch\ecom-rt` (no spaces).

## Phase 1 — Portable Toolchain
- **Status:** Done
- **Installed into `.tools/`:** `uv`, Temurin JDK `21.0.13.1`, Kafka `4.3.2`, NiFi `2.12.0`, MySQL `8.4.0`.
- **Python `.venv/`:** Python 3.11.18 via `uv`, `pyspark==4.2.1`, `kafka-python==2.2.15`, `pandas`, `pymysql`, `cryptography`, `requests`, `python-dotenv`, `pytest`.
- **Acceptance:** `java -version` = 21 from `.tools/jdk`, `.venv` imports (`pyspark, kafka, pymysql, pandas`) passed.

## Phase 2 — Kafka (KRaft) + MySQL Up
- **Status:** Done
- **Kafka:** KRaft single-broker (`localhost:9092`, controller `9093`); patched `kafka-run-class.bat` wildcard classpath for Windows command-line length; `raw-events` (3), `clean-events` (3), `rejected-events` (1) topics created.
- **MySQL:** Portable MySQL 8.4.0 on port `3307`; `ecom_rt` DB, `bigdata` user, 6 tables (`sql/schema.sql`) and 5 views (`sql/views.sql`) applied.
- **Acceptance:** `status.ps1` shows Kafka & MySQL UP; `tests/smoke_kafka.ps1` passed.

## Phase 3 — Producer (`producer/producer.py`)
- **Status:** Done
- **Built:** `producer/producer.py` (chunked CSV reader, `NaN` -> `null`, `user_session` partition key, `acks='all'`, rate/speedup throttling, SIGINT flush), `scripts/run-producer.ps1`, `data/README.md`, and `data/sample_20k.csv`.
- **Acceptance:** `--max-rows 1000` published 1,000 messages (`325 + 345 + 330 = 1000` across 3 partitions); `kafka-console-consumer` confirmed 9-field JSON with `null` for empty fields.

## Phase 4 — NiFi ETL (`nifi/build_flow.py`)
- **Status:** Done
- **Built:** `nifi/build_flow.py` (REST API builder + `--import` + `--force`), `scripts/build-nifi-flow.ps1`, `nifi/flow-definition.json`, `docs/nifi-flow.md`, and `tests/verify_pipeline.py`.
- **Verified:** `Ecom-ETL` process group created, controller services (`Kafka3ConnectionService`, `JsonTreeReader`, `JsonRecordSetWriter`) enabled, flow started, and `flow-definition.json` exported.

## Phase 5 — Spark Structured Streaming
- **Status:** Done
- **Built:** `spark/common.py`, `spark/stream_analytics.py` (6 streaming queries: `sales_per_minute`, `event_counts_per_minute`, `product_window_stats`, `category_sales_window`, `session_funnel`, `rejected_counts`), `scripts/run-spark.ps1`, `docs/spark-jobs.md`.
- **Verified:** `winutils.exe` + `hadoop.dll` installed in `.tools/hadoop/bin`, `spark-sql-kafka-0-10_2.13:4.2.1` cached in `.tools/ivy`, `SparkSession` (`4.2.1`) started cleanly.

## Phase 6 — Runbook & Reset
- **Status:** Done
- **Built:** `docs/runbook.md` (end-to-end startup, live MySQL view queries, shutdown) and `scripts/reset.ps1` (safe `-Force` state reset).

## Phase 7 — Documentation
- **Status:** Done
- **Built:** `README.md`, `docs/architecture.md` (Mermaid + event journey), `docs/discussion-qa.md` (5-minute demo script + 30 Q&As).

## Phase 8 — New Device Handoff
- **Status:** Done
- **Built:** `docs/new-device-setup.md` with verified zero-admin reproduction steps (`git clone` -> `setup.ps1` -> `start-all.ps1` -> `create-topics.ps1` -> `build-nifi-flow.ps1 --import` -> `run-spark.ps1` -> `run-producer.ps1`).

## Phase 9 — Optional Extras
- **Status:** Done
- **Built:** `docker/docker-compose.yml` (Kafka KRaft, NiFi 2.12.0, MySQL 8.4) and `dashboard/app.py` (Streamlit live dashboard).
