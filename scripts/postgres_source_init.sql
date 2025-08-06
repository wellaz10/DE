-- Create the airflow database for Airflow metadata
CREATE DATABASE airflow;
-- SQL script to initialize the PostgreSQL source database with a transactions table and sample data
CREATE TABLE IF NOT EXISTS transactions (
    id SERIAL PRIMARY KEY,
    account_id INT,
    amount NUMERIC(12,2),
    currency VARCHAR(10),
    transaction_time TIMESTAMP,
    description TEXT
);

INSERT INTO transactions (account_id, amount, currency, transaction_time, description) VALUES
(101, 2500.00, 'USD', '2025-08-01 10:00:00', 'Salary payment'),
(102, -150.75, 'USD', '2025-08-02 12:30:00', 'ATM withdrawal'),
(101, -200.00, 'USD', '2025-08-03 09:15:00', 'Online purchase'),
(103, 5000.00, 'EUR', '2025-08-04 14:45:00', 'Investment income');
