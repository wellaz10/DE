-- Dimension Tables

-- Time dimension
CREATE TABLE IF NOT EXISTS dim_time (
    time_key SERIAL PRIMARY KEY,
    date_actual DATE NOT NULL,
    year INT NOT NULL,
    quarter INT NOT NULL,
    month INT NOT NULL,
    day INT NOT NULL,
    day_of_week INT NOT NULL,
    day_name VARCHAR(9) NOT NULL,
    month_name VARCHAR(9) NOT NULL,
    quarter_name VARCHAR(2) NOT NULL,
    weekend_flag BOOLEAN NOT NULL
);

-- Customer dimension
CREATE TABLE IF NOT EXISTS dim_customer (
    customer_key SERIAL PRIMARY KEY,
    customer_id VARCHAR(50) NOT NULL,
    customer_name VARCHAR(100),
    customer_email VARCHAR(100),
    customer_country VARCHAR(50),
    customer_region VARCHAR(50),
    customer_segment VARCHAR(50),
    created_date TIMESTAMP NOT NULL,
    modified_date TIMESTAMP NOT NULL
);

-- Transaction Type dimension
CREATE TABLE IF NOT EXISTS dim_transaction_type (
    transaction_type_key SERIAL PRIMARY KEY,
    transaction_type_code VARCHAR(20) NOT NULL,
    transaction_type_name VARCHAR(50) NOT NULL,
    transaction_category VARCHAR(50),
    risk_level VARCHAR(20),
    created_date TIMESTAMP NOT NULL,
    modified_date TIMESTAMP NOT NULL
);

-- Currency dimension
CREATE TABLE IF NOT EXISTS dim_currency (
    currency_key SERIAL PRIMARY KEY,
    currency_code CHAR(3) NOT NULL,
    currency_name VARCHAR(50) NOT NULL,
    exchange_rate DECIMAL(10,6),
    rate_date DATE,
    created_date TIMESTAMP NOT NULL,
    modified_date TIMESTAMP NOT NULL
);

-- Status dimension
CREATE TABLE IF NOT EXISTS dim_status (
    status_key SERIAL PRIMARY KEY,
    status_code VARCHAR(20) NOT NULL,
    status_name VARCHAR(50) NOT NULL,
    status_description TEXT,
    is_final BOOLEAN NOT NULL,
    created_date TIMESTAMP NOT NULL,
    modified_date TIMESTAMP NOT NULL
);

-- Fact Table
CREATE TABLE IF NOT EXISTS fact_transactions (
    transaction_key BIGSERIAL PRIMARY KEY,
    time_key INT REFERENCES dim_time(time_key),
    customer_key INT REFERENCES dim_customer(customer_key),
    transaction_type_key INT REFERENCES dim_transaction_type(transaction_type_key),
    currency_key INT REFERENCES dim_currency(currency_key),
    status_key INT REFERENCES dim_status(status_key),
    transaction_amount DECIMAL(15,2) NOT NULL,
    transaction_amount_usd DECIMAL(15,2) NOT NULL,
    transaction_date TIMESTAMP NOT NULL,
    source_system VARCHAR(20) NOT NULL,
    created_date TIMESTAMP NOT NULL,
    modified_date TIMESTAMP NOT NULL,
    batch_id VARCHAR(50),
    CONSTRAINT fk_time FOREIGN KEY (time_key) REFERENCES dim_time(time_key),
    CONSTRAINT fk_customer FOREIGN KEY (customer_key) REFERENCES dim_customer(customer_key),
    CONSTRAINT fk_transaction_type FOREIGN KEY (transaction_type_key) REFERENCES dim_transaction_type(transaction_type_key),
    CONSTRAINT fk_currency FOREIGN KEY (currency_key) REFERENCES dim_currency(currency_key),
    CONSTRAINT fk_status FOREIGN KEY (status_key) REFERENCES dim_status(status_key)
);

-- Indexes for better query performance
CREATE INDEX idx_fact_trans_date ON fact_transactions(transaction_date);
CREATE INDEX idx_fact_trans_customer ON fact_transactions(customer_key);
CREATE INDEX idx_fact_trans_type ON fact_transactions(transaction_type_key);
CREATE INDEX idx_fact_trans_currency ON fact_transactions(currency_key);
CREATE INDEX idx_fact_trans_status ON fact_transactions(status_key);

-- Sample analytical queries
COMMENT ON TABLE fact_transactions IS 'Fact table storing all financial transactions';
COMMENT ON TABLE dim_time IS 'Time dimension for date-based analysis';
COMMENT ON TABLE dim_customer IS 'Customer dimension for customer-based analysis';
COMMENT ON TABLE dim_transaction_type IS 'Transaction type dimension for categorizing transactions';
COMMENT ON TABLE dim_currency IS 'Currency dimension for currency conversion and analysis';
COMMENT ON TABLE dim_status IS 'Status dimension for tracking transaction states';
