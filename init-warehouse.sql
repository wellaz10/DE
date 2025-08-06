-- Create schema for the data warehouse
CREATE SCHEMA IF NOT EXISTS public;

-- Create dimension tables
CREATE TABLE dim_accounts (
    account_key SERIAL PRIMARY KEY,
    account_id VARCHAR(10) UNIQUE,
    account_name VARCHAR(100),
    account_type VARCHAR(50),
    current_balance DECIMAL(15, 2),
    created_at TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE dim_dates (
    date_key SERIAL PRIMARY KEY,
    full_date DATE UNIQUE,
    year INTEGER,
    month INTEGER,
    day INTEGER,
    quarter INTEGER,
    is_weekend BOOLEAN
);

-- Create fact table
CREATE TABLE fact_transactions (
    transaction_key SERIAL PRIMARY KEY,
    transaction_id VARCHAR(10) UNIQUE,
    account_key INTEGER REFERENCES dim_accounts(account_key),
    date_key INTEGER REFERENCES dim_dates(date_key),
    amount DECIMAL(15, 2),
    transaction_type VARCHAR(50),
    source_system VARCHAR(50),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create indexes
CREATE INDEX idx_fact_transactions_date ON fact_transactions(date_key);
CREATE INDEX idx_fact_transactions_account ON fact_transactions(account_key);

-- Create views for reporting
CREATE VIEW vw_daily_transactions AS
SELECT 
    d.full_date,
    COUNT(*) as transaction_count,
    SUM(f.amount) as total_amount
FROM fact_transactions f
JOIN dim_dates d ON f.date_key = d.date_key
GROUP BY d.full_date
ORDER BY d.full_date;
