-- sql/create_tables.sql
-- Criação das tabelas no Amazon Redshift
-- Execute via Query Editor v2 ou psql

-- ── Schema ────────────────────────────────────────────────────────────────────
CREATE SCHEMA IF NOT EXISTS pipeline;

-- ── Tabela de pedidos (destino do ETL) ───────────────────────────────────────
CREATE TABLE IF NOT EXISTS pipeline.orders (
    order_id             VARCHAR(64)     NOT NULL,
    customer_id          VARCHAR(64),
    customer_name        VARCHAR(255),
    country              VARCHAR(100),
    order_date           TIMESTAMP,
    status               VARCHAR(20),
    amount               DECIMAL(18, 2),
    amount_with_discount DECIMAL(18, 2),
    discount_pct         DECIMAL(5, 4),
    quantity             INTEGER,
    order_tier           VARCHAR(10),
    order_year           INTEGER,
    order_month          INTEGER,
    order_dow            INTEGER,
    _processed_at        TIMESTAMP       DEFAULT GETDATE(),
    _process_date        VARCHAR(10),

    PRIMARY KEY (order_id)
)
DISTSTYLE KEY
DISTKEY (customer_id)
SORTKEY (order_date);

-- ── View analítica: resumo por mês e status ───────────────────────────────────
CREATE OR REPLACE VIEW pipeline.vw_orders_monthly AS
SELECT
    order_year,
    order_month,
    status,
    country,
    COUNT(*)                        AS total_orders,
    SUM(amount)                     AS gross_revenue,
    SUM(amount_with_discount)       AS net_revenue,
    AVG(amount)                     AS avg_order_value,
    COUNT(DISTINCT customer_id)     AS unique_customers
FROM pipeline.orders
GROUP BY 1, 2, 3, 4;

-- ── View analítica: top clientes ──────────────────────────────────────────────
CREATE OR REPLACE VIEW pipeline.vw_top_customers AS
SELECT
    customer_id,
    customer_name,
    country,
    COUNT(*)                    AS total_orders,
    SUM(amount_with_discount)   AS lifetime_value,
    MIN(order_date)             AS first_order,
    MAX(order_date)             AS last_order
FROM pipeline.orders
WHERE status = 'COMPLETED'
GROUP BY 1, 2, 3
ORDER BY lifetime_value DESC;
