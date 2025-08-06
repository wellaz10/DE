-- Sample Analytical Queries for Financial Data Warehouse

-- 1. Daily Transaction Summary
SELECT 
    dt.date_actual,
    COUNT(*) as total_transactions,
    SUM(ft.transaction_amount_usd) as total_amount_usd,
    AVG(ft.transaction_amount_usd) as avg_transaction_amount_usd
FROM fact_transactions ft
JOIN dim_time dt ON ft.time_key = dt.time_key
GROUP BY dt.date_actual
ORDER BY dt.date_actual DESC;

-- 2. Transaction Volume by Customer Segment and Quarter
SELECT 
    dc.customer_segment,
    dt.quarter_name,
    dt.year,
    COUNT(*) as transaction_count,
    SUM(ft.transaction_amount_usd) as total_amount_usd
FROM fact_transactions ft
JOIN dim_customer dc ON ft.customer_key = dc.customer_key
JOIN dim_time dt ON ft.time_key = dt.time_key
GROUP BY dc.customer_segment, dt.quarter_name, dt.year
ORDER BY dt.year DESC, dt.quarter_name;

-- 3. Transaction Status Distribution by Type
SELECT 
    dtt.transaction_type_name,
    ds.status_name,
    COUNT(*) as status_count,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (PARTITION BY dtt.transaction_type_name), 2) as status_percentage
FROM fact_transactions ft
JOIN dim_transaction_type dtt ON ft.transaction_type_key = dtt.transaction_type_key
JOIN dim_status ds ON ft.status_key = ds.status_key
GROUP BY dtt.transaction_type_name, ds.status_name
ORDER BY dtt.transaction_type_name, status_count DESC;

-- 4. Currency Usage Trends
SELECT 
    dc.currency_code,
    dt.month_name,
    dt.year,
    COUNT(*) as transaction_count,
    SUM(ft.transaction_amount) as total_original_amount,
    SUM(ft.transaction_amount_usd) as total_usd_amount
FROM fact_transactions ft
JOIN dim_currency dc ON ft.currency_key = dc.currency_key
JOIN dim_time dt ON ft.time_key = dt.time_key
GROUP BY dc.currency_code, dt.month_name, dt.year
ORDER BY dt.year DESC, dt.month_name;

-- 5. Risk Level Analysis
SELECT 
    dtt.risk_level,
    dc.customer_segment,
    COUNT(*) as transaction_count,
    SUM(ft.transaction_amount_usd) as total_amount_usd,
    AVG(ft.transaction_amount_usd) as avg_amount_usd
FROM fact_transactions ft
JOIN dim_transaction_type dtt ON ft.transaction_type_key = dtt.transaction_type_key
JOIN dim_customer dc ON ft.customer_key = dc.customer_key
GROUP BY dtt.risk_level, dc.customer_segment
ORDER BY dtt.risk_level, total_amount_usd DESC;

-- 6. Weekend vs Weekday Transaction Patterns
SELECT 
    dt.weekend_flag,
    dtt.transaction_type_name,
    COUNT(*) as transaction_count,
    AVG(ft.transaction_amount_usd) as avg_amount_usd
FROM fact_transactions ft
JOIN dim_time dt ON ft.time_key = dt.time_key
JOIN dim_transaction_type dtt ON ft.transaction_type_key = dtt.transaction_type_key
GROUP BY dt.weekend_flag, dtt.transaction_type_name
ORDER BY dtt.transaction_type_name, dt.weekend_flag;
