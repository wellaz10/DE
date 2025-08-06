"""
Real-time transaction processor
"""
import json
import redis
import time
from datetime import datetime
import psycopg2
from typing import Dict, Any
import os

# Redis configuration
REDIS_HOST = 'redis'
REDIS_PORT = 6379
REDIS_STREAM = 'financial_transactions'
CONSUMER_GROUP = 'transaction_processors'
CONSUMER_NAME = 'processor1'

def get_warehouse_conn():
    """Get data warehouse connection"""
    return psycopg2.connect(
        dbname='financial_warehouse',
        user=os.getenv('POSTGRES_USER'),
        password=os.getenv('POSTGRES_PASSWORD'),
        host='postgres_warehouse',
        port=5432
    )

def process_transaction(transaction: Dict[str, Any]):
    """Process a single transaction and store in real-time analytics tables"""
    conn = get_warehouse_conn()
    cursor = conn.cursor()
    
    try:
        # Create real-time analytics tables if they don't exist
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS realtime_transactions (
                transaction_id VARCHAR(50) PRIMARY KEY,
                customer_id VARCHAR(50) NOT NULL,
                transaction_type VARCHAR(20) NOT NULL,
                amount DECIMAL(15,2) NOT NULL,
                currency VARCHAR(10) NOT NULL,
                status VARCHAR(20) NOT NULL,
                transaction_date TIMESTAMP NOT NULL,
                source_system VARCHAR(20) NOT NULL,
                processing_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            
            CREATE TABLE IF NOT EXISTS realtime_metrics (
                metric_key SERIAL PRIMARY KEY,
                metric_name VARCHAR(50) NOT NULL,
                metric_value DECIMAL(15,2) NOT NULL,
                currency VARCHAR(10) NOT NULL,
                calculation_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """)
        
        # Insert transaction into real-time transactions table
        cursor.execute("""
            INSERT INTO realtime_transactions (
                transaction_id, customer_id, transaction_type,
                amount, currency, status, transaction_date, source_system
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """, (
            transaction['transaction_id'],
            transaction['customer_id'],
            transaction['transaction_type'],
            transaction['amount'],
            transaction['currency'],
            transaction['status'],
            datetime.fromisoformat(transaction['transaction_date']),
            transaction['source_system']
        ))
        
        # Update real-time metrics
        # 1. Total transaction volume in last hour
        cursor.execute("""
            INSERT INTO realtime_metrics (metric_name, metric_value, currency)
            SELECT 
                'HOURLY_VOLUME',
                COALESCE(SUM(amount), 0),
                currency
            FROM realtime_transactions
            WHERE transaction_date >= NOW() - INTERVAL '1 hour'
            GROUP BY currency;
        """)
        
        # 2. Success rate in last 5 minutes
        cursor.execute("""
            INSERT INTO realtime_metrics (metric_name, metric_value, currency)
            SELECT 
                'SUCCESS_RATE_5MIN',
                COALESCE(
                    SUM(CASE WHEN status = 'COMPLETED' THEN 1 ELSE 0 END)::DECIMAL / 
                    COUNT(*)::DECIMAL * 100,
                    0
                ),
                'PCT'
            FROM realtime_transactions
            WHERE transaction_date >= NOW() - INTERVAL '5 minutes';
        """)
        
        # 3. Transaction frequency per minute
        cursor.execute("""
            INSERT INTO realtime_metrics (metric_name, metric_value, currency)
            SELECT 
                'TRANSACTIONS_PER_MINUTE',
                COALESCE(COUNT(*)::DECIMAL / 5, 0),
                'COUNT'
            FROM realtime_transactions
            WHERE transaction_date >= NOW() - INTERVAL '5 minutes';
        """)
        
        conn.commit()
        print(f"Processed transaction: {transaction['transaction_id']}")
        
    except Exception as e:
        conn.rollback()
        print(f"Error processing transaction: {str(e)}")
        raise e
    
    finally:
        cursor.close()
        conn.close()

def process_stream():
    """Process transactions from Redis stream"""
    redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT)
    
    # Create consumer group if it doesn't exist
    try:
        redis_client.xgroup_create(REDIS_STREAM, CONSUMER_GROUP, mkstream=True)
    except redis.exceptions.ResponseError:
        print("Consumer group already exists")
    
    print("Starting real-time transaction processing...", flush=True)
    counter = 0
    while True:
        try:
            # Read new messages from the stream
            messages = redis_client.xreadgroup(
                CONSUMER_GROUP,
                CONSUMER_NAME,
                {REDIS_STREAM: '>'},
                count=1,
                block=1000
            )
            
            if messages:
                for stream_name, stream_messages in messages:
                    for message_id, message in stream_messages:
                        # Process the transaction
                        transaction = json.loads(message[b'data'])
                        process_transaction(transaction)
                        
                        # Acknowledge the message
                        redis_client.xack(REDIS_STREAM, CONSUMER_GROUP, message_id)
                        
                        counter += 1
                        if counter % 10 == 0:  # Log every 10 transactions
                            print(f"Processed {counter} transactions. Latest: {transaction['transaction_id']}, Message ID: {message_id}", flush=True)
            
        except Exception as e:
            print(f"Error in stream processing: {str(e)}", flush=True)
            time.sleep(1)

if __name__ == "__main__":
    process_stream()
