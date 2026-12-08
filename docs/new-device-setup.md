# New Device Setup

1. Clone the repository and install Python dependencies:
   ```bash
   git clone https://github.com/MostafaMattar1945/e-commerce.git
   cd e-commerce
   pip install -r requirements.txt
   ```
2. Ensure **Java 17 or 21** is installed and `JAVA_HOME` is set.
3. On **Windows**, ensure `HADOOP_HOME` points to a folder containing `bin\winutils.exe` and `bin\hadoop.dll` and add `%HADOOP_HOME%\bin` to `PATH` in your shell.
4. Before starting Spark on a fresh Kafka broker, clear the old checkpoint offsets:
   - PowerShell: `.\scripts\reset-spark-checkpoint.ps1`
   - Bash: `./scripts/reset-spark-checkpoint.sh`
5. Follow the exact 6-step run order in `README.md`.
6. **Git warning:** Running Spark/NiFi updates `ecommerce_analytics.db` and `spark_checkpoint_sqlite/`. Check `git status` before committing so you don't accidentally commit runtime state.
