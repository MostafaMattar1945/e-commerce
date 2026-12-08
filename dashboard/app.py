"""
Optional Streamlit Real-time E-commerce Analytics Dashboard.

Purpose: Queries MySQL analytics tables/views and displays live charts
         for sales per minute, top products, conversion, and abandoned carts.
Inputs:  .env (MYSQL_*).
Outputs: Interactive Streamlit web UI.
"""

import os
import pandas as pd
import pymysql
import streamlit as st
from dotenv import load_dotenv

load_dotenv()

st.set_page_config(page_title="Real-time E-commerce Analytics", layout="wide")
st.title("Real-time E-commerce Sales Analytics")


def query_df(sql: str) -> pd.DataFrame:
    conn = pymysql.connect(
        host=os.getenv("MYSQL_HOST", "127.0.0.1"),
        port=int(os.getenv("MYSQL_PORT", "3307")),
        user=os.getenv("MYSQL_USER", "bigdata"),
        password=os.getenv("MYSQL_PASSWORD", "ChangeMe"),
        database=os.getenv("MYSQL_DB", "ecom_rt"),
    )
    try:
        return pd.read_sql(sql, conn)
    finally:
        conn.close()


if st.button("Refresh"):
    st.rerun()

conv = query_df("SELECT * FROM vw_conversion_summary")
if not conv.empty:
    row = conv.iloc[0]
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Total Sessions", int(row["total_sessions"] or 0))
    c2.metric("Purchases", int(row["purchase_sessions"] or 0))
    c3.metric("View -> Purchase %", f"{row['view_to_purchase_pct'] or 0}%")
    c4.metric("Cart -> Purchase %", f"{row['cart_to_purchase_pct'] or 0}%")

st.subheader("Sales Per Minute (UTC)")
sales = query_df("SELECT window_start, revenue, purchases FROM sales_per_minute ORDER BY window_start")
if not sales.empty:
    st.line_chart(sales.set_index("window_start")["revenue"])

col_left, col_right = st.columns(2)
with col_left:
    st.subheader("Top 10 Products (Latest Hour)")
    st.dataframe(query_df("SELECT * FROM vw_top_products_latest"), use_container_width=True)

with col_right:
    st.subheader("Abandoned Carts (Sample)")
    st.dataframe(query_df("SELECT * FROM vw_abandoned_carts LIMIT 25"), use_container_width=True)
