# Pipeline Runbook (`ecom-rt`)

Run all PowerShell commands from the repository root (`ecom-rt/`).

## 1. Start infrastructure (Kafka + MySQL)
```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\start-all.ps1
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\create-topics.ps1
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\status.ps1
```

## 2. Start Apache NiFi & deploy the `Ecom-ETL` flow
```powershell
. .\scripts\env.ps1
Start-Process -FilePath "$env:NIFI_HOME\bin\nifi.cmd" -ArgumentList "start" -WindowStyle Hidden
# Wait until port 8443 is UP (check with scripts\status.ps1), then:
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\build-nifi-flow.ps1
```

## 3. Start Spark Structured Streaming (in a dedicated terminal)
```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\run-spark.ps1 -v
```

## 4. Run the Kafka Producer (in another terminal)
```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\run-producer.ps1 --csv data/sample_20k.csv --max-rows 20000 --rate 500
```

## 5. Watch MySQL analytics views live
```powershell
. .\scripts\env.ps1
& "$env:MYSQL_HOME\bin\mysql.exe" -h 127.0.0.1 -P 3307 -u bigdata -pChangeMe ecom_rt -e "
  SELECT * FROM vw_conversion_summary;
  SELECT * FROM vw_top_products_latest LIMIT 5;
  SELECT COUNT(*) AS abandoned_carts FROM vw_abandoned_carts;
"
```

## 6. Stop everything
```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\stop-all.ps1
```
