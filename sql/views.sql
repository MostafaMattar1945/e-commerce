-- Analytics SQL Views for Real-time E-commerce Dashboard & Queries

-- Top 10 selling products in the most recent 1-hour window
CREATE OR REPLACE VIEW vw_top_products_latest AS
SELECT
    p.window_start,
    p.window_end,
    p.product_id,
    p.brand,
    p.purchases,
    p.revenue,
    p.views,
    p.carts
FROM product_window_stats p
WHERE p.window_start = (SELECT MAX(window_start) FROM product_window_stats)
ORDER BY p.purchases DESC, p.revenue DESC
LIMIT 10;

-- Hourly product trend using MySQL 8 LAG() window function
CREATE OR REPLACE VIEW vw_product_trend AS
SELECT
    window_start,
    product_id,
    brand,
    purchases,
    LAG(purchases) OVER (PARTITION BY product_id ORDER BY window_start) AS prev_hour_purchases,
    CASE
        WHEN LAG(purchases) OVER (PARTITION BY product_id ORDER BY window_start) IS NULL THEN NULL
        WHEN LAG(purchases) OVER (PARTITION BY product_id ORDER BY window_start) = 0 THEN NULL
        ELSE ROUND(
            ((purchases - LAG(purchases) OVER (PARTITION BY product_id ORDER BY window_start))
            / LAG(purchases) OVER (PARTITION BY product_id ORDER BY window_start)) * 100, 2
        )
    END AS change_pct,
    CASE
        WHEN LAG(purchases) OVER (PARTITION BY product_id ORDER BY window_start) IS NULL THEN 'NEW'
        WHEN purchases > LAG(purchases) OVER (PARTITION BY product_id ORDER BY window_start) THEN 'UP'
        WHEN purchases < LAG(purchases) OVER (PARTITION BY product_id ORDER BY window_start) THEN 'DOWN'
        ELSE 'FLAT'
    END AS trend_label
FROM product_window_stats;

-- Sessions that added to cart but never purchased (cart abandonment)
CREATE OR REPLACE VIEW vw_abandoned_carts AS
SELECT
    user_session,
    user_id,
    first_event_time,
    last_event_time,
    cart_events
FROM session_funnel
WHERE carted = 1 AND purchased = 0;

-- Overall visitor conversion summary
CREATE OR REPLACE VIEW vw_conversion_summary AS
SELECT
    COUNT(*) AS total_sessions,
    SUM(viewed) AS view_sessions,
    SUM(carted) AS cart_sessions,
    SUM(purchased) AS purchase_sessions,
    ROUND(SUM(purchased) * 100.0 / NULLIF(SUM(viewed), 0), 2) AS view_to_purchase_pct,
    ROUND(SUM(purchased) * 100.0 / NULLIF(SUM(carted), 0), 2) AS cart_to_purchase_pct
FROM session_funnel;

-- Hourly conversion breakdown by session first_event_time
CREATE OR REPLACE VIEW vw_conversion_hourly AS
SELECT
    DATE_FORMAT(first_event_time, '%Y-%m-%d %H:00:00') AS hour_start,
    COUNT(*) AS total_sessions,
    SUM(viewed) AS view_sessions,
    SUM(carted) AS cart_sessions,
    SUM(purchased) AS purchase_sessions,
    ROUND(SUM(purchased) * 100.0 / NULLIF(SUM(viewed), 0), 2) AS view_to_purchase_pct
FROM session_funnel
WHERE first_event_time IS NOT NULL
GROUP BY DATE_FORMAT(first_event_time, '%Y-%m-%d %H:00:00')
ORDER BY hour_start;
