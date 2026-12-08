"""
Pipeline Acceptance Verifier for NiFi (Phase 4) and Spark (Phase 5).

Purpose: Compares Kafka topic offsets / MySQL table totals against pandas ground truth
         on the same input CSV slice.
Inputs:  --stage {nifi,spark}, --csv, --max-rows
Outputs: Pass/fail table; exits 0 on pass, 1 on fail.
"""

import argparse
import os
import subprocess
import sys
from pathlib import Path

import pandas as pd
import pymysql
from dotenv import load_dotenv


def compute_ground_truth(csv_path: str, max_rows: int) -> dict:
    df = pd.read_csv(csv_path, nrows=max_rows if max_rows > 0 else None)
    valid_types = {"view", "cart", "remove_from_cart", "purchase"}

    missing_ids = df["user_id"].isna() | df["product_id"].isna() | df["user_session"].isna()
    bad_type = ~df["event_type"].isin(valid_types)
    price_num = pd.to_numeric(df["price"], errors="coerce")
    bad_price = price_num.isna() | (price_num <= 0)
    bad_time = df["event_time"].isna()

    is_invalid = missing_ids | bad_type | bad_price | bad_time
    valid_df = df[~is_invalid].copy()
    valid_df["price"] = pd.to_numeric(valid_df["price"])

    return {
        "total": len(df),
        "valid_count": len(valid_df),
        "rejected_count": int(is_invalid.sum()),
        "valid_df": valid_df,
    }


def get_topic_offset_sum(topic: str) -> int:
    kafka_home = os.getenv("KAFKA_HOME", "")
    bat = str(Path(kafka_home) / "bin" / "windows" / "kafka-get-offsets.bat")
    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
    res = subprocess.run(
        [bat, "--bootstrap-server", bootstrap, "--topic", topic],
        capture_output=True,
        text=True,
        shell=True,
    )
    total = 0
    for line in res.stdout.splitlines():
        parts = line.strip().split(":")
        if len(parts) == 3 and parts[2].isdigit():
            total += int(parts[2])
    return total


def verify_nifi(gt: dict) -> int:
    raw = get_topic_offset_sum(os.getenv("TOPIC_RAW", "raw-events"))
    clean = get_topic_offset_sum(os.getenv("TOPIC_CLEAN", "clean-events"))
    rejected = get_topic_offset_sum(os.getenv("TOPIC_REJECTED", "rejected-events"))

    print(f"Kafka offsets -> raw={raw}, clean={clean}, rejected={rejected}, clean+rejected={clean + rejected}")
    print(f"Pandas truth  -> total={gt['total']}, valid={gt['valid_count']}, rejected={gt['rejected_count']}")

    ok = (raw == clean + rejected) and (rejected == gt["rejected_count"]) and (clean == gt["valid_count"])
    print("[PASS] NiFi ETL verification passed." if ok else "[FAIL] NiFi ETL verification failed.")
    return 0 if ok else 1


def verify_spark(gt: dict) -> int:
    vdf = gt["valid_df"]
    conn = pymysql.connect(
        host=os.getenv("MYSQL_HOST", "127.0.0.1"),
        port=int(os.getenv("MYSQL_PORT", "3307")),
        user=os.getenv("MYSQL_USER", "bigdata"),
        password=os.getenv("MYSQL_PASSWORD", "ChangeMe"),
        database=os.getenv("MYSQL_DB", "ecom_rt"),
    )
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COALESCE(SUM(revenue), 0), COALESCE(SUM(purchases), 0) FROM sales_per_minute")
            db_rev, db_purch = cur.fetchone()

            cur.execute("SELECT COUNT(*), SUM(purchased), SUM(CASE WHEN carted=1 AND purchased=0 THEN 1 ELSE 0 END) FROM session_funnel")
            db_sess, db_purch_sess, db_aband_sess = cur.fetchone()
    finally:
        conn.close()

    purch_df = vdf[vdf["event_type"] == "purchase"]
    gt_rev = round(float(purch_df["price"].sum()), 2)
    gt_purch = int(len(purch_df))
    gt_sess = int(vdf["user_session"].nunique())

    checks = [
        ("total_revenue", float(db_rev), gt_rev, abs(float(db_rev) - gt_rev) <= 0.01),
        ("total_purchases", int(db_purch), gt_purch, int(db_purch) == gt_purch),
        ("distinct_sessions", int(db_sess or 0), gt_sess, int(db_sess or 0) == gt_sess),
    ]
    all_ok = True
    for name, actual, expected, passed in checks:
        status = "PASS" if passed else "FAIL"
        print(f"[{status}] {name}: actual={actual}, expected={expected}")
        if not passed:
            all_ok = False
    return 0 if all_ok else 1


def main() -> int:
    load_dotenv()
    parser = argparse.ArgumentParser()
    parser.add_argument("--stage", required=True, choices=["nifi", "spark"])
    parser.add_argument("--csv", default="data/sample_20k.csv")
    parser.add_argument("--max-rows", type=int, default=1000)
    args = parser.parse_args()

    gt = compute_ground_truth(args.csv, args.max_rows)
    if args.stage == "nifi":
        return verify_nifi(gt)
    return verify_spark(gt)


if __name__ == "__main__":
    sys.exit(main())
