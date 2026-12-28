-- Azure SQL serving layer for BI tools (Power BI, Tableau, Excel).
-- Load Gold marts from the lakehouse, then expose curated views.

IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'gold')
    EXEC('CREATE SCHEMA gold');
GO

IF OBJECT_ID('gold.mart_daily_revenue', 'U') IS NULL
BEGIN
    CREATE TABLE gold.mart_daily_revenue (
        revenue_date DATE NOT NULL PRIMARY KEY,
        gross_revenue DECIMAL(18, 2) NOT NULL,
        net_revenue DECIMAL(18, 2) NOT NULL,
        completed_orders INT NOT NULL,
        refunded_orders INT NOT NULL,
        total_orders INT NOT NULL,
        aov DECIMAL(18, 2) NOT NULL,
        refund_rate DECIMAL(9, 4) NOT NULL,
        new_customers INT NOT NULL,
        returning_customers INT NOT NULL,
        loaded_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
    );
END
GO

IF OBJECT_ID('gold.dim_customers', 'U') IS NULL
BEGIN
    CREATE TABLE gold.dim_customers (
        customer_id NVARCHAR(32) NOT NULL PRIMARY KEY,
        full_name NVARCHAR(200) NOT NULL,
        email NVARCHAR(320) NOT NULL,
        country NVARCHAR(8) NULL,
        city NVARCHAR(80) NULL,
        signup_date DATE NULL,
        is_active BIT NOT NULL,
        lifetime_orders INT NOT NULL,
        lifetime_net_revenue DECIMAL(18, 2) NOT NULL,
        customer_segment NVARCHAR(32) NOT NULL,
        is_current BIT NOT NULL
    );
END
GO

IF OBJECT_ID('gold.fct_orders', 'U') IS NULL
BEGIN
    CREATE TABLE gold.fct_orders (
        order_item_id NVARCHAR(32) NOT NULL PRIMARY KEY,
        order_id NVARCHAR(32) NOT NULL,
        customer_id NVARCHAR(32) NOT NULL,
        product_id NVARCHAR(32) NOT NULL,
        order_date DATE NOT NULL,
        status NVARCHAR(32) NOT NULL,
        currency CHAR(3) NOT NULL,
        quantity INT NOT NULL,
        unit_price DECIMAL(18, 2) NOT NULL,
        net_amount DECIMAL(18, 2) NOT NULL,
        is_completed BIT NOT NULL,
        is_refunded BIT NOT NULL
    );
    CREATE INDEX ix_fct_orders_order_date ON gold.fct_orders (order_date);
    CREATE INDEX ix_fct_orders_customer ON gold.fct_orders (customer_id);
END
GO

CREATE OR ALTER VIEW gold.vw_daily_revenue AS
SELECT
    revenue_date,
    gross_revenue,
    net_revenue,
    completed_orders,
    refunded_orders,
    total_orders,
    aov,
    refund_rate,
    new_customers,
    returning_customers,
    new_customers + returning_customers AS active_customers
FROM gold.mart_daily_revenue;
GO

CREATE OR ALTER VIEW gold.vw_customer_360 AS
SELECT
    c.customer_id,
    c.full_name,
    c.email,
    c.country,
    c.city,
    c.customer_segment,
    c.lifetime_orders,
    c.lifetime_net_revenue,
    COUNT(DISTINCT f.order_id) AS served_orders,
    SUM(CASE WHEN f.is_completed = 1 THEN f.net_amount ELSE 0 END) AS served_net_revenue
FROM gold.dim_customers AS c
LEFT JOIN gold.fct_orders AS f
    ON c.customer_id = f.customer_id
WHERE c.is_current = 1
GROUP BY
    c.customer_id,
    c.full_name,
    c.email,
    c.country,
    c.city,
    c.customer_segment,
    c.lifetime_orders,
    c.lifetime_net_revenue;
GO

CREATE OR ALTER VIEW gold.vw_revenue_last_14_days AS
SELECT
    revenue_date,
    net_revenue,
    completed_orders,
    aov,
    refund_rate
FROM gold.mart_daily_revenue
WHERE revenue_date >= DATEADD(DAY, -14, CAST(SYSUTCDATETIME() AS DATE));
GO
