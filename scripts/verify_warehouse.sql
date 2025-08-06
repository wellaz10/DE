-- Check total rows in fact_transactions
SELECT COUNT(*) as total_rows FROM fact_transactions;

-- Sample of fact_transactions with dimension data
SELECT 
    ft.transaction_id,
    ft.account_id,
    da.customer_name,
    da.account_type,
    ft.amount,
    ft.currency_code,
    dc.currency_name,
    ft.transaction_time,
    ft.description
FROM fact_transactions ft
JOIN dim_account da ON ft.account_id = da.account_id
JOIN dim_currency dc ON ft.currency_code = dc.currency_code
ORDER BY ft.transaction_time DESC
LIMIT 10;

-- Transaction summary by currency
SELECT 
    ft.currency_code,
    dc.currency_name,
    COUNT(*) as transaction_count,
    SUM(amount) as total_amount
FROM fact_transactions ft
JOIN dim_currency dc ON ft.currency_code = dc.currency_code
GROUP BY ft.currency_code, dc.currency_name;

-- Transaction summary by account
SELECT 
    ft.account_id,
    da.customer_name,
    da.account_type,
    COUNT(*) as transaction_count,
    SUM(amount) as total_amount
FROM fact_transactions ft
JOIN dim_account da ON ft.account_id = da.account_id
GROUP BY ft.account_id, da.customer_name, da.account_type
ORDER BY ft.account_id;
