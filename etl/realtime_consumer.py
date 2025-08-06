"""
Real-time transaction consumer. Subscribes to Redis channel 'transactions', processes messages, and stores them in the warehouse.
"""
import os
import json
import redis
import psycopg2
from dotenv import load_dotenv

load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '../.env'))

r = redis.Redis(host='redis', port=6379, decode_responses=True)
pubsub = r.pubsub()
pubsub.subscribe('transactions')

pg_warehouse_conn = psycopg2.connect(
    host='postgres-warehouse',
    port=5432,
    dbname='financial_warehouse',
    user=os.getenv('POSTGRES_USER'),
    password=os.getenv('POSTGRES_PASSWORD')
)

def store_transaction(txn):
    with pg_warehouse_conn.cursor() as cur:
        sql = """
        INSERT INTO fact_transactions (account_id, currency_code, amount, transaction_time, description)
        VALUES (%s, %s, %s, %s, %s)
        """
        cur.execute(sql, (
            txn['account_id'],
            txn['currency'],
            txn['amount'],
            txn['transaction_time'],
            txn['description']
        ))
        pg_warehouse_conn.commit()

print("Listening for real-time transactions...")
for message in pubsub.listen():
    if message['type'] == 'message':
        txn = json.loads(message['data'])
        print(f"Received: {txn}")
        store_transaction(txn)
