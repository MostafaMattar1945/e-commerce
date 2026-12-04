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
