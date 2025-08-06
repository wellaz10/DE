-- Sample queries for analytics on the data warehouse star schema

-- 1. Total transaction amount by account and currency
SELECT a.customer_name, c.currency_name, SUM(f.amount) AS total_amount
FROM fact_transactions f
JOIN dim_account a ON f.account_id = a.account_id
JOIN dim_currency c ON f.currency_code = c.currency_code
GROUP BY a.customer_name, c.currency_name
ORDER BY total_amount DESC;

-- 2. Daily transaction totals for each account
SELECT a.customer_name, DATE(f.transaction_time) AS day, SUM(f.amount) AS daily_total
FROM fact_transactions f
JOIN dim_account a ON f.account_id = a.account_id
GROUP BY a.customer_name, day
ORDER BY day DESC, daily_total DESC;

-- 3. Top 5 largest transactions
SELECT f.*, a.customer_name, c.currency_name
FROM fact_transactions f
JOIN dim_account a ON f.account_id = a.account_id
JOIN dim_currency c ON f.currency_code = c.currency_code
ORDER BY ABS(f.amount) DESC
LIMIT 5;
