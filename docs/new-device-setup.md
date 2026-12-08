# New Device Setup Guide (Zero-Admin Windows)

Follow these exact steps to reproduce the entire pipeline on a fresh Windows 10/11 machine without admin rights:

1. **Clone into a short, space-free path**
   ```powershell
   git clone https://github.com/MostafaMattar1945/e-commerce.git C:\work\ecom-rt
   cd C:\work\ecom-rt
   ```
2. **Download and unpack all portable tools** (`uv`, JDK 21, Kafka 4.3.2, NiFi 2.12.0, MySQL 8.4.0, Python 3.11 `.venv`)
   ```powershell
   powershell -NoProfile -ExecutionPolicy Bypass -File scripts\setup.ps1
   ```
   *(If `setup.ps1` creates `.env`, keep the defaults or update `MYSQL_PASSWORD`.)*
3. *(Optional)* Place the full Kaggle `2020-Feb.csv` into `data/2020-Feb.csv`, or use the committed `data/sample_20k.csv`.
4. **Start Kafka + MySQL and create topics**
   ```powershell
   powershell -NoProfile -ExecutionPolicy Bypass -File scripts\start-all.ps1
   powershell -NoProfile -ExecutionPolicy Bypass -File scripts\create-topics.ps1
   ```
5. **Start NiFi and import the exported flow**
   ```powershell
   . .\scripts\env.ps1
   Start-Process -FilePath "$env:NIFI_HOME\bin\nifi.cmd" -ArgumentList "start" -WindowStyle Hidden
   # Wait until port 8443 is UP (scripts\status.ps1), then:
   powershell -NoProfile -ExecutionPolicy Bypass -File scripts\build-nifi-flow.ps1 --import
   ```
6. **Run Spark (Terminal 1) and Producer (Terminal 2)**
   ```powershell
   powershell -NoProfile -ExecutionPolicy Bypass -File scripts\run-spark.ps1 -v
   powershell -NoProfile -ExecutionPolicy Bypass -File scripts\run-producer.ps1 --csv data/sample_20k.csv --max-rows 20000 --rate 500
   ```
