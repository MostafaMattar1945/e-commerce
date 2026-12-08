import os
import sqlite3

DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ecommerce_analytics.db")
conn = sqlite3.connect(DB_PATH)
cursor = conn.cursor()

print("\n=== 1. TOP-SELLING PRODUCTS (الأكثر مبيعاً) ===")
cursor.execute("""
    SELECT product,
           SUM(views) AS views,
           SUM(cart_adds) AS cart_adds,
           SUM(purchases) AS purchases,
           ROUND(SUM(total_revenue), 2) AS revenue
    FROM product_metrics
    GROUP BY product
    ORDER BY purchases DESC, revenue DESC
    LIMIT 5
""")
for row in cursor.fetchall():
    print(row)

print("\n=== 2. MOST ABANDONED CARTS (الأكثر تركاً في السلة) ===")
cursor.execute("""
    SELECT product,
           SUM(cart_adds) AS total_added,
           SUM(purchases) AS total_bought,
           SUM(abandoned_carts) AS abandoned
    FROM product_metrics
    GROUP BY product
    HAVING abandoned > 0
    ORDER BY abandoned DESC
    LIMIT 5
""")
for row in cursor.fetchall():
    print(row)

print("\n=== 3. POPULARITY TREND DURING THE DAY (اتجاه الشعبية خلال اليوم) ===")
cursor.execute("""
    WITH hourly AS (
        SELECT product,
               substr(window_start, 1, 13) AS hour_slot,
               SUM(views + cart_adds + purchases) AS score
        FROM product_metrics
        GROUP BY product, hour_slot
    ),
    trends AS (
        SELECT product,
               hour_slot,
               score,
               LAG(score) OVER (PARTITION BY product ORDER BY hour_slot) AS prev_score
        FROM hourly
    )
    SELECT product,
           hour_slot,
           prev_score,
           score,
           CASE
               WHEN prev_score IS NULL THEN 'NEW'
               WHEN score > prev_score THEN 'INCREASING'
               WHEN score < prev_score THEN 'DECREASING'
               ELSE 'STABLE'
           END AS trend
    FROM trends
    WHERE prev_score IS NOT NULL
    ORDER BY hour_slot DESC, score DESC
    LIMIT 10
""")
for row in cursor.fetchall():
    print(row)

conn.close()