# E-Commerce Real-Time Analytics Pipeline

Real-time clickstream analytics pipeline over e-commerce events (`2020-Jan.csv`) using **Apache Kafka**, **Apache NiFi**, **Spark Structured Streaming**, and **SQLite**.

```
2020-Jan.csv
  -> producer-with-data.py
  -> Kafka (raw_ecommerce_events)
  -> Apache NiFi (5 processors: ConsumeKafka -> QueryRecord -> UpdateAttribute -> JoltTransformJSON -> PublishKafka)
  -> Kafka (cleaned_ecommerce_events)
  -> spark_streamingtodata.py (1m Tumbling Window + 1m Watermark, 15s Trigger)
  -> SQLite (ecommerce_analytics.db / product_metrics)
  -> analysis.py
```

## Prerequisites
- **Python 3.10+** with `pip install -r requirements.txt` (`pyspark==4.2.1`, `kafka-python==2.2.15`)
- **Java 17 or 21** (`JAVA_HOME` set)
- **Apache Kafka** (KRaft mode on `localhost:9092`)
- **Apache NiFi 2.12.0** (`https://localhost:8443/nifi`)
- **Windows only:** `winutils.exe` + `hadoop.dll` with `HADOOP_HOME` set in your shell

## Exact Run Order
1. **Start Kafka** (`localhost:9092`).
2. **Create Kafka topics:** `raw_ecommerce_events` and `cleaned_ecommerce_events`.
3. **Start NiFi** (`https://localhost:8443/nifi`), import/build the flow (`nifi/README.md`), enable the 3 controller services (`Kafka3ConnectionService`, `JsonTreeReader`, `JsonRecordSetWriter`), and start all 5 processors.
4. **Start Spark first** (`python spark_streamingtodata.py`) and wait until the streaming query is active — it uses `startingOffsets = latest`, so it must be running before events arrive.
5. **Run Producer:** `python producer-with-data.py` (~16.7 min for all 20,000 rows at 20 msg/s; `Ctrl+C` to stop early).
6. **Run Analysis:** `python analysis.py` at any time to query `ecommerce_analytics.db`.

## Resetting Spark Checkpoints on a New Device
`spark_checkpoint_sqlite/` stores Kafka offsets from the original run. On a fresh Kafka broker, delete `spark_checkpoint_sqlite/` before starting Spark:
- PowerShell: `.\scripts\reset-spark-checkpoint.ps1`
- Bash: `./scripts/reset-spark-checkpoint.sh`

## Known Quirks & Guide
- See [docs/known-quirks.md](docs/known-quirks.md) for dataset, NiFi, and Spark caveats.
- Open `E-Commerce Pipeline.html` in any browser for the full interactive Arabic/English viva guide.

---

## Architecture & Per-Member Flow Graphs

### Member 1 — Overall Architecture
```mermaid
flowchart LR
    CSV["2020-Jan.csv (20,000 rows, 9 cols)"] --> PROD["producer-with-data.py (20 msg/s)"]
    PROD --> RAW["Kafka: raw_ecommerce_events"]
    RAW --> NIFI["Apache NiFi (5 processors, drops 9.3% invalid)"]
    NIFI --> CLEAN["Kafka: cleaned_ecommerce_events"]
    CLEAN --> SPARK["spark_streamingtodata.py (1m window, 15s trigger)"]
    SPARK --> DB["SQLite: ecommerce_analytics.db (16,064 rows)"]
    DB --> AN["analysis.py (3 business queries)"]
```

### Member 2 — Producer (`producer-with-data.py`)
```mermaid
flowchart LR
    R["CSV Row (DictReader)"] --> P["Parse price (bad/empty -> None)"]
    P --> N["Product name (brand (id) or Product_id)"]
    N --> M["event_map (cart -> add_to_cart)"]
    M --> J["JSON -> UTF-8 bytes (value_serializer)"]
    J --> S["producer.send (no key, sleep 0.05s) -> flush()"]
```

### Member 3 — NiFi: Read & Filter
```mermaid
flowchart LR
    RAW["Kafka: raw_ecommerce_events"] --> CK["ConsumeKafka (earliest, nifi-etl-group)"]
    CK --> QR["QueryRecord (WHERE price > 0, drops 1,861 rows)"]
    QR --> VP["valid_price (90.7% pass)"]
```

### Member 4 — NiFi: Prepare & Publish
```mermaid
flowchart LR
    UA["UpdateAttribute (3 Attributes in memory)"] --> JT["JoltTransformJSON (Modify-Overwrite into JSON Content)"]
    JT --> PK["PublishKafka (Content only, Replicated)"]
    PK --> CLEAN["Kafka: cleaned_ecommerce_events"]
```

### Member 5 — Spark: Setup & ReadStream
```mermaid
flowchart LR
    SS["SparkSession (shuffle=2, 512m)"] --> RS["readStream (latest, maxOffsets=5000)"]
    RS --> FJ["from_json (11-field StructType)"]
    FJ --> NR["Narrow Ops: coalesce(product) + cast(event_time)"]
```

### Member 6 — Spark: Aggregation & Write
```mermaid
flowchart LR
    WM["withWatermark (1 minute)"] --> GB["groupBy(window 1m, product) [Shuffle]"]
    GB --> AG["agg (views, cart_adds, purchases, total_revenue)"]
    AG --> FB["foreachBatch -> INSERT OR REPLACE into product_metrics"]
```

### Member 7 — SQLite & Analysis (`analysis.py`)
```mermaid
flowchart LR
    PM["product_metrics (12 cols, PK: window_start+product)"] --> Q1["Q1: Top-Selling Products (SUM + ORDER BY)"]
    PM --> Q2["Q2: Most Abandoned Carts (HAVING abandoned > 0)"]
    PM --> Q3["Q3: Popularity Trend (Hourly CTE + LAG() OVER)"]
```
