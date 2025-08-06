"""
Real-time financial transaction simulator
"""
import random
import time
import json
import redis
from datetime import datetime
import os

# Redis configuration
REDIS_HOST = 'redis'
REDIS_PORT = 6379
REDIS_STREAM = 'financial_transactions'

# Transaction configuration
TRANSACTION_TYPES = ['PAYMENT', 'TRANSFER', 'DEPOSIT', 'WITHDRAWAL', 'FX_TRADE']
CURRENCIES = ['USD', 'EUR', 'GBP', 'JPY', 'CHF']
STATUSES = ['PENDING', 'COMPLETED', 'FAILED']
CUSTOMER_IDS = [f'CUST{i:04d}' for i in range(1, 101)]  # 100 sample customers

def generate_transaction():
    """Generate a random financial transaction"""
    amount = round(random.uniform(10, 10000), 2)
    currency = random.choice(CURRENCIES)
    
    transaction = {
        'transaction_id': f'TXN{int(time.time() * 1000)}',
        'customer_id': random.choice(CUSTOMER_IDS),
        'transaction_type': random.choice(TRANSACTION_TYPES),
        'amount': amount,
        'currency': currency,
        'status': random.choice(STATUSES),
        'transaction_date': datetime.now().isoformat(),
        'source_system': 'REAL_TIME'
    }
    return transaction

def simulate_transactions():
    """Simulate real-time financial transactions and send to Redis stream"""
    redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT)
    
    print("Starting transaction simulation...", flush=True)
    counter = 0
    while True:
        try:
            # Generate a transaction
            transaction = generate_transaction()
            
            # Add to Redis stream
            stream_id = redis_client.xadd(
                REDIS_STREAM,
                {
                    'data': json.dumps(transaction),
                    'timestamp': str(time.time())
                }
            )
            
            counter += 1
            if counter % 10 == 0:  # Log every 10 transactions
                print(f"Generated {counter} transactions. Latest: {transaction['transaction_id']}, Stream ID: {stream_id}", flush=True)
            
            # Random delay between transactions (100ms to 2s)
            time.sleep(random.uniform(0.1, 2))
            
        except Exception as e:
            print(f"Error generating transaction: {str(e)}", flush=True)
            time.sleep(1)

if __name__ == "__main__":
    simulate_transactions()
