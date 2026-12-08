-- Run on the LH_Gold SQL analytics endpoint.
-- Read-only views for analysts and external tools (Excel, Data House, ad-hoc SQL);
-- Power BI uses the Direct Lake model instead.

CREATE OR ALTER VIEW dbo.vw_daily_city_kpis AS
SELECT d.[date],
       s.city,
       c.region,
       COUNT(DISTINCT CASE WHEN s.is_cancelled = 0 THEN s.order_id END)            AS orders,
       SUM(CASE WHEN s.is_cancelled = 0 THEN s.net_amount_sar ELSE 0 END)         AS net_sales_sar,
       SUM(CASE WHEN s.is_cancelled = 0 AND p.is_rx = 1 THEN s.net_amount_sar ELSE 0 END) AS rx_sales_sar,
       COUNT(DISTINCT CASE WHEN s.is_cancelled = 1 THEN s.order_id END)            AS cancelled_orders
FROM dbo.fact_sales s
JOIN dbo.dim_date d    ON d.date_key = s.order_date_key
JOIN dbo.dim_city c    ON c.city = s.city
JOIN dbo.dim_product p ON p.product_sk = s.product_sk
GROUP BY d.[date], s.city, c.region;
GO

CREATE OR ALTER VIEW dbo.vw_delivery_sla AS
SELECT f.city,
       f.vendor_id,
       f.temp_controlled,
       COUNT(*)                                              AS deliveries,
       AVG(CAST(f.delivery_minutes AS FLOAT))                AS avg_minutes,
       AVG(CASE WHEN f.is_on_time = 1 THEN 1.0 ELSE 0.0 END) AS on_time_rate
FROM dbo.fact_delivery f
GROUP BY f.city, f.vendor_id, f.temp_controlled;
GO

-- Data-quality monitor over Silver (cross-database query on the same workspace)
CREATE OR ALTER VIEW dbo.vw_dq_open_issues AS
SELECT q.source_name,
       r.value         AS failed_rule,
       q.status,
       COUNT(*)        AS records,
       MAX(q.quarantined_at) AS last_seen
FROM LH_Silver.dbo.dq_quarantine q
CROSS APPLY OPENJSON(CAST(q.failed_rules AS NVARCHAR(MAX))) r
GROUP BY q.source_name, r.value, q.status;
GO
