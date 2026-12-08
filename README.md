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
