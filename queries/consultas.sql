SELECT 'silver.dim_customers' AS table_name, COUNT(*) AS rows FROM silver.dim_customers
UNION ALL SELECT 'silver.dim_products', COUNT(*) FROM silver.dim_products
UNION ALL SELECT 'silver.dim_stores', COUNT(*) FROM silver.dim_stores
UNION ALL SELECT 'silver.dim_salespersons', COUNT(*) FROM silver.dim_salespersons
UNION ALL SELECT 'silver.dim_campaigns', COUNT(*) FROM silver.dim_campaigns
UNION ALL SELECT 'silver.dim_dates', COUNT(*) FROM silver.dim_dates
UNION ALL SELECT 'silver.fact_sales', COUNT(*) FROM silver.fact_sales;

-------------
SELECT d.[year], p.category, SUM(f.total_amount) AS total_sales
FROM silver.fact_sales f
JOIN silver.dim_dates d ON f.sales_date = d.full_date
JOIN silver.dim_products p ON f.product_sk = p.product_sk
GROUP BY d.[year], p.category
ORDER BY d.[year], p.category;

--------------

SELECT TOP (10) p.product_name, SUM(f.total_amount) AS total_sales
FROM silver.fact_sales f
JOIN silver.dim_products p ON f.product_sk = p.product_sk
GROUP BY p.product_name
ORDER BY total_sales DESC;

--------------

SELECT s.store_location, c.customer_segment, SUM(f.total_amount) AS total_sales
FROM silver.fact_sales f
JOIN silver.dim_stores s ON f.store_sk = s.store_sk
JOIN silver.dim_customers c ON f.customer_sk = c.customer_sk
GROUP BY s.store_location, c.customer_segment
ORDER BY total_sales DESC;
