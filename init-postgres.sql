-- Create tables
CREATE TABLE accounts (
    account_id VARCHAR(10) PRIMARY KEY,
    account_name VARCHAR(100),
    account_type VARCHAR(50),
    balance DECIMAL(15, 2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE transactions (
    transaction_id VARCHAR(10) PRIMARY KEY,
    account_id VARCHAR(10) REFERENCES accounts(account_id),
    amount DECIMAL(15, 2),
    transaction_type VARCHAR(50),
    transaction_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Insert sample data
INSERT INTO accounts (account_id, account_name, account_type, balance)
VALUES
    ('A1001', 'John Doe', 'savings', 5000.00),
    ('A1002', 'Jane Smith', 'checking', 3500.50);

INSERT INTO transactions (transaction_id, account_id, amount, transaction_type)
VALUES
    ('T1001', 'A1001', 1000.00, 'deposit'),
    ('T1002', 'A1002', 500.50, 'withdrawal');
