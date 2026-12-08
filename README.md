# Real-time E-commerce Sales Analytics (Kafka + NiFi + Spark + MySQL)

End-to-end real-time data pipeline over e-commerce clickstream events (`2020-Feb.csv` / `sample_20k.csv`), running **100% portably on Windows without admin rights**.

```
CSV -> Python Producer -> Kafka (raw-events) -> Apache NiFi (Ecom-ETL)
  -> Kafka (clean-events / rejected-events) -> Spark Structured Streaming -> MySQL 8.4
```

```mermaid
flowchart TB
    subgraph S1["1. Ingestion (Python Producer)"]
        CSV["data/sample_20k.csv<br/>(or data/2020-Feb.csv)"] -->|"read_csv(chunksize=10000)"| PROD["producer/producer.py<br/>(launched by scripts/run-producer.ps1)"]
    end

    subgraph S2["2. Raw Message Bus (Kafka KRaft)"]
        PROD -->|"JSON, key=user_session, acks=all"| RAW["Kafka Topic: raw-events (3 partitions)<br/>config/kafka-server.properties"]
    end

    subgraph S3["3. Real-Time ETL (Apache NiFi: Ecom-ETL)"]
        RAW -->|"ConsumeKafka_Raw"| EVAL["EvaluateJsonPath_Fields<br/>(extract ev_* attributes)"]
        EVAL -->|"matched"| ATTR["UpdateAttribute_Validate<br/>(set reject_reason)"]
        ATTR --> ROUTE["RouteOnAttribute_ValidOrInvalid"]
        ROUTE -->|"unmatched (valid)"| UCLEAN["UpdateRecord_Clean<br/>(fill 'unknown' + processed_at)"]
        ROUTE -->|"invalid"| UREJ["UpdateRecord_Rejected<br/>(add reject_reason)"]
        EVAL -->|"failure / unmatched"| PUBREJ
        UCLEAN --> PUBCLEAN["PublishKafka_Clean"]
        UREJ --> PUBREJ["PublishKafka_Rejected"]
    end

    subgraph S4["4. Cleaned & Rejected Streams (Kafka)"]
        PUBCLEAN --> CLEAN["Kafka Topic: clean-events (3 partitions)"]
        PUBREJ --> REJ["Kafka Topic: rejected-events (1 partition)"]
    end

    subgraph S5["5. Stream Analytics (Spark Structured Streaming)"]
        CLEAN -->|"readStream + 10m watermark"| SPARK["spark/stream_analytics.py<br/>+ spark/common.py<br/>(launched by scripts/run-spark.ps1)"]
        REJ -->|"readStream"| SPARK
    end

    subgraph S6["6. Storage & Analytics Views (MySQL 8.4)"]
        SPARK -->|"foreachBatch pymysql upserts"| TABLES["sql/schema.sql (6 tables):<br/>sales_per_minute, event_counts_per_minute,<br/>product_window_stats, category_sales_window,<br/>session_funnel, rejected_counts"]
        TABLES --> VIEWS["sql/views.sql (5 views):<br/>vw_top_products_latest, vw_product_trend,<br/>vw_abandoned_carts, vw_conversion_summary,<br/>vw_conversion_hourly"]
        VIEWS --> DASH["dashboard/app.py<br/>(optional Streamlit UI)"]
    end
```

---

## 1. Prerequisites
- **OS:** Windows 10 or 11 (no admin rights required)
- **Network:** Internet access (for first-time portable tool downloads)
- **Disk space:** ~8 GB free
- **Path rule:** Clone into a **short path with NO spaces** (e.g. `C:\work\ecom-rt`). Kafka `.bat` scripts and Windows `MAX_PATH` fail if the path contains spaces.

---

## 2. First-Time Setup (New Device)

1. **Clone the repository:**
   ```powershell
   git clone https://github.com/MostafaMattar1945/e-commerce.git C:\work\ecom-rt
   cd C:\work\ecom-rt
   ```

2. **Run the portable toolchain installer:**
   ```powershell
   powershell -NoProfile -ExecutionPolicy Bypass -File scripts\setup.ps1
   ```
   This downloads and extracts `uv`, Temurin JDK 21, Kafka 4.3.2, NiFi 2.12.0, MySQL 8.4.0, and Python 3.11 (`.venv/`) into `.tools/`, and creates `.env` from `.env.example`.

3. **(Optional) Full dataset:**
   Download `2020-Feb.csv` from Kaggle (see [data/README.md](data/README.md)) and place it at `data/2020-Feb.csv`. A 20,000-row sample (`data/sample_20k.csv`) is already included so you can test immediately.

---

## 3. Running the Pipeline

Run all commands from the repository root (`C:\work\ecom-rt`).

### Step 1 — Start Kafka & MySQL and create topics
```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\start-all.ps1
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\create-topics.ps1
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\status.ps1
```
Verify that **Kafka Broker (port 9092)** and **MySQL (port 3307)** show `[UP]`.

### Step 2 — Start Apache NiFi & deploy the `Ecom-ETL` flow
```powershell
. .\scripts\env.ps1
Start-Process -FilePath "$env:NIFI_HOME\bin\nifi.cmd" -ArgumentList "start" -WindowStyle Hidden
```
Wait ~60–90 seconds until `scripts\status.ps1` shows **NiFi UI/API (port 8443)** `[UP]`, then import/start the flow:
```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\build-nifi-flow.ps1 --import
```
*(If NiFi generated a random username/password on first start in `.tools\nifi\nifi-2.12.0\logs\nifi-app.log`, update `NIFI_USER` and `NIFI_PASSWORD` in `.env` before running `build-nifi-flow.ps1`.)*

### Step 3 — View the NiFi Flow Canvas (Optional)
1. Open **`https://localhost:8443/nifi`** in your browser.
2. Accept the self-signed certificate warning (*Advanced -> Proceed to localhost*).
3. Sign in with `NIFI_USER` / `NIFI_PASSWORD` from `.env`.
4. Double-click the **`Ecom-ETL`** Process Group to inspect the live processors and queues.

### Step 4 — Start Spark Structured Streaming (Terminal 2)
```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\run-spark.ps1 -v
```
*(First run downloads `spark-sql-kafka-0-10_2.13` into `.tools/ivy`.)*

### Step 5 — Run the Kafka Producer (Terminal 3)
```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\run-producer.ps1 --csv data/sample_20k.csv --max-rows 20000 --rate 500
```

---

## 4. Inspecting Results in MySQL

```powershell
. .\scripts\env.ps1
& "$env:MYSQL_HOME\bin\mysql.exe" -h 127.0.0.1 -P 3307 -u bigdata -pChangeMe ecom_rt -e "
  SELECT * FROM vw_conversion_summary;
  SELECT * FROM vw_top_products_latest LIMIT 5;
  SELECT COUNT(*) AS abandoned_carts FROM vw_abandoned_carts;
"
```

### Optional: Streamlit Dashboard
```powershell
. .\scripts\env.ps1
.venv\Scripts\streamlit.exe run dashboard\app.py
```

---

## 5. Stopping & Resetting
- **Stop all services:**
  ```powershell
  powershell -NoProfile -ExecutionPolicy Bypass -File scripts\stop-all.ps1
  ```
- **Reset all local data/checkpoints (requires `-Force`):**
  ```powershell
  powershell -NoProfile -ExecutionPolicy Bypass -File scripts\reset.ps1 -Force
  ```

---

## 6. Further Documentation
- [docs/architecture.md](docs/architecture.md) — Architecture diagram & single-event journey
- [docs/nifi-flow.md](docs/nifi-flow.md) — NiFi controller services & processor breakdown
- [docs/spark-jobs.md](docs/spark-jobs.md) — Spark streaming queries & MySQL upserts
- [docs/discussion-qa.md](docs/discussion-qa.md) — 5-minute demo script & 30+ Q&As
- [docs/new-device-setup.md](docs/new-device-setup.md) — Quick handoff checklist
