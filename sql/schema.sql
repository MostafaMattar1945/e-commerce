-- Real-time E-commerce Analytics Schema (all timestamps in UTC, event-time based)

CREATE TABLE IF NOT EXISTS sales_per_minute (
    window_start DATETIME NOT NULL,
    window_end DATETIME NOT NULL,
    revenue DECIMAL(18,2) NOT NULL,
    purchases INT NOT NULL,
    PRIMARY KEY (window_start)
);

CREATE TABLE IF NOT EXISTS event_counts_per_minute (
    window_start DATETIME NOT NULL,
    event_type VARCHAR(20) NOT NULL,
    events INT NOT NULL,
    PRIMARY KEY (window_start, event_type)
);

-- 1-hour tumbling windows per product; powers top-sellers and trending views
CREATE TABLE IF NOT EXISTS product_window_stats (
    window_start DATETIME NOT NULL,
    window_end DATETIME NOT NULL,
    product_id BIGINT NOT NULL,
    brand VARCHAR(100),
    views INT NOT NULL,
    carts INT NOT NULL,
    removes INT NOT NULL,
    purchases INT NOT NULL,
    revenue DECIMAL(18,2) NOT NULL,
    PRIMARY KEY (window_start, product_id)
);

CREATE TABLE IF NOT EXISTS category_sales_window (
    window_start DATETIME NOT NULL,
    category_id BIGINT NOT NULL,
    purchases INT NOT NULL,
    revenue DECIMAL(18,2) NOT NULL,
    PRIMARY KEY (window_start, category_id)
);

-- Session-level funnel state maintained via upserts in Spark foreachBatch
CREATE TABLE IF NOT EXISTS session_funnel (
    user_session VARCHAR(64) NOT NULL PRIMARY KEY,
    user_id BIGINT,
    first_event_time DATETIME,
    last_event_time DATETIME,
    viewed TINYINT NOT NULL DEFAULT 0,
    carted TINYINT NOT NULL DEFAULT 0,
    purchased TINYINT NOT NULL DEFAULT 0,
    cart_events INT NOT NULL DEFAULT 0,
    purchase_events INT NOT NULL DEFAULT 0
);

-- Rejected event counts from NiFi rejected-events topic
CREATE TABLE IF NOT EXISTS rejected_counts (
    window_start DATETIME NOT NULL,
    reject_reason VARCHAR(40) NOT NULL,
    events INT NOT NULL,
    PRIMARY KEY (window_start, reject_reason)
);
