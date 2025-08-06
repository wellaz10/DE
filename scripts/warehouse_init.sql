-- SQL script to initialize the PostgreSQL data warehouse with a star schema for financial transactions
-- Dimension tables
CREATE TABLE IF NOT EXISTS dim_account (
    account_id INT PRIMARY KEY,
    account_type VARCHAR(50),
    customer_name VARCHAR(100)
);

CREATE TABLE IF NOT EXISTS dim_currency (
    currency_code VARCHAR(10) PRIMARY KEY,
    currency_name VARCHAR(50)
);

-- Fact table
CREATE TABLE IF NOT EXISTS fact_transactions (
    transaction_id SERIAL PRIMARY KEY,
    account_id INT REFERENCES dim_account(account_id),
    currency_code VARCHAR(10) REFERENCES dim_currency(currency_code),
    amount NUMERIC(12,2),
    transaction_time TIMESTAMP,
    description TEXT
);

-- Sample dimension data
INSERT INTO dim_account (account_id, account_type, customer_name) VALUES
(101, 'Checking', 'Alice Smith'),
(102, 'Savings', 'Bob Johnson'),
(103, 'Investment', 'Carol Lee'),
(201, 'Checking', 'David Kim'),
(202, 'Savings', 'Eva Brown'),
(203, 'Investment', 'Frank Green')
ON CONFLICT (account_id) DO NOTHING;

INSERT INTO dim_currency (currency_code, currency_name) VALUES
('USD', 'US Dollar'),
('EUR', 'Euro')
ON CONFLICT (currency_code) DO NOTHING;
