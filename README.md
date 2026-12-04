# Real-time E-commerce Sales Analytics

End-to-end real-time data pipeline built with **Apache Kafka (KRaft)**, **Apache NiFi**, **Spark Structured Streaming (PySpark)**, and **MySQL 8.4** — running 100% portably on Windows without admin rights.

## Prerequisites
- Windows 10/11 (no admin rights required)
- Internet connection + ~8 GB free disk space
- **Short path with no spaces** (e.g. `C:\work\ecom-rt`)

## 10-Minute Quick Start
```powershell
# 1. Clone and enter a short, space-free path
git clone https://github.com/MostafaMattar1945/e-commerce.git C:\work\ecom-rt
cd C:\work\ecom-rt

# 2. Download & unpack portable tools (uv, JDK 21, Kafka, NiFi, MySQL, Python 3.11)
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\setup.ps1

# 3. Start Kafka + MySQL and create topics
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\start-all.ps1
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\create-topics.ps1

# 4. Start NiFi and import/build the ETL flow
. .\scripts\env.ps1
Start-Process -FilePath "$env:NIFI_HOME\bin\nifi.cmd" -ArgumentList "start" -WindowStyle Hidden
# Wait until port 8443 is UP (scripts\status.ps1), then:
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\build-nifi-flow.ps1 --import

# 5. Start Spark Streaming (Terminal 1) and Producer (Terminal 2)
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\run-spark.ps1 -v
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\run-producer.ps1 --csv data/sample_20k.csv --max-rows 20000 --rate 500
```

See [docs/runbook.md](docs/runbook.md) for live MySQL queries, [docs/architecture.md](docs/architecture.md) for the event walk-through, and [docs/discussion-qa.md](docs/discussion-qa.md) for the 5-minute demo script and Q&A.
