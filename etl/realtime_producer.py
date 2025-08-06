"""
Simulated real-time transaction producer. Publishes random transactions to Redis channel 'transactions'.
"""
import os
import json
import random
import time
import redis
from datetime import datetime

accounts = [101, 102, 103, 201, 202, 203]
currencies = ['USD', 'EUR']
descriptions = ['POS purchase', 'ATM withdrawal', 'Salary', 'Transfer', 'Bonus', 'Bill payment']

r = redis.Redis(host='redis', port=6379, decode_responses=True)

while True:
    txn = {
        'account_id': random.choice(accounts),
        'amount': round(random.uniform(-1000, 5000), 2),
        'currency': random.choice(currencies),
        'transaction_time': datetime.utcnow().isoformat(),
        'description': random.choice(descriptions)
    }
    r.publish('transactions', json.dumps(txn))
    print(f"Published: {txn}")
    time.sleep(random.uniform(0.5, 2.0))
