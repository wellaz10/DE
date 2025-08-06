def remove_id_field(data):
    for row in data:
        row.pop('id', None)
    return data
def normalize_currency_field(data):
    for row in data:
        if 'currency' in row:
            row['currency_code'] = row.pop('currency')
    return data
def remove_mongo_id(data):
    for row in data:
        row.pop('_id', None)
    return data
"""
ETL script to extract data from MongoDB and PostgreSQL, transform it, and load into the data warehouse (PostgreSQL).
"""

import os
import psycopg2
import pymongo
from datetime import datetime
from dotenv import load_dotenv
from bson import ObjectId
from config import PG_USER, PG_PASSWORD, MONGO_USER, MONGO_PASSWORD
def convert_objectids(data):
    for row in data:
        for k, v in row.items():
            if isinstance(v, ObjectId):
                row[k] = str(v)
    return data

def remove_currency_field(data):
    for row in data:
        row.pop('currency', None)
    return data

# Print connection details for debugging
print(f"Connecting to databases with:")
print(f"PostgreSQL user: {PG_USER}")
print(f"MongoDB user: {MONGO_USER}")

# MongoDB connection
mongo_client = pymongo.MongoClient(
    host='mongodb',
    port=27017,
    username=MONGO_USER,
    password=MONGO_PASSWORD,
    authSource='admin'
)
mongo_db = mongo_client['financial_docs']

# PostgreSQL source connection
pg_source_conn = psycopg2.connect(
    host='postgres-source',
    port=5432,
    dbname='financial_source',
    user=PG_USER,
    password=PG_PASSWORD
)

# PostgreSQL warehouse connection
pg_warehouse_conn = psycopg2.connect(
    host='postgres-warehouse',
    port=5432,
    dbname='financial_warehouse',
    user=PG_USER,
    password=PG_PASSWORD
)

def extract_from_mongo():
    # Example: extract all documents from a collection
    collection = mongo_db['transactions']
    data = list(collection.find())
    print(f"Extracted {len(data)} rows from MongoDB")
    return data

def extract_from_postgres():
    # Example: extract all rows from a table
    with pg_source_conn.cursor() as cur:
        cur.execute('SELECT * FROM transactions')
        columns = [desc[0] for desc in cur.description]
        rows = cur.fetchall()
        data = [dict(zip(columns, row)) for row in rows]
        print(f"Extracted {len(data)} rows from PostgreSQL")
        return data

def transform(data):
    print(f"\nTransforming {len(data)} rows")
    transformed_data = []
    for row in data:
        # Ensure required fields exist and are properly mapped
        transformed_row = {
            'account_id': row.get('account_id'),
            'amount': row.get('amount'),
            'currency_code': row.get('currency_code', row.get('currency')),  # Try both names
            'transaction_time': row.get('transaction_time', datetime.now().isoformat()),
            'description': row.get('description', '')
        }
        # Only add rows that have required fields
        if transformed_row['account_id'] and transformed_row['amount'] and transformed_row['currency_code']:
            transformed_data.append(transformed_row)
    
    print(f"Transformed {len(transformed_data)} valid rows")
    return transformed_data

def load_to_warehouse(data, table_name):
    print(f"\nLoading {len(data)} rows into {table_name}")
    with pg_warehouse_conn.cursor() as cur:
        for row in data:
            # Example: insert statement (adjust columns as needed)
            columns = ','.join(row.keys())
            values = ','.join(['%s'] * len(row))
            sql = f"INSERT INTO {table_name} ({columns}) VALUES ({values}) ON CONFLICT DO NOTHING;"
            cur.execute(sql, list(row.values()))
        pg_warehouse_conn.commit()
    print(f"Successfully loaded data into {table_name}")

def data_quality_checks(table_name):
    """Basic data quality checks: nulls and duplicates."""
    with pg_warehouse_conn.cursor() as cur:
        # Detailed Null check
        print("\nChecking for NULL values:")
        for column in ['account_id', 'amount', 'currency_code']:
            cur.execute(f"SELECT COUNT(*) FROM {table_name} WHERE {column} IS NULL;")
            null_count = cur.fetchone()[0]
            print(f"- {column}: {null_count} NULL values")
        
        # Overall Null check
        cur.execute(f"SELECT COUNT(*) FROM {table_name} WHERE account_id IS NULL OR amount IS NULL OR currency_code IS NULL;")
        total_null_count = cur.fetchone()[0]
        
        # Duplicate check (by account_id, amount, currency_code, transaction_time)
        cur.execute(f"""
            SELECT COUNT(*) FROM (
                SELECT account_id, amount, currency_code, transaction_time, COUNT(*) 
                FROM {table_name} 
                GROUP BY account_id, amount, currency_code, transaction_time 
                HAVING COUNT(*) > 1
            ) AS dup;
        """)
        dup_count = cur.fetchone()[0]
        
        print(f"\nData Quality Summary:")
        print(f"- Total rows with NULL values: {total_null_count}")
        print(f"- Duplicate transactions: {dup_count}")
        
        if total_null_count > 0 or dup_count > 0:
            raise Exception(f"Data quality check failed: {total_null_count} NULLs, {dup_count} duplicates.")

def main():
    mongo_data = extract_from_mongo()
    mongo_data = convert_objectids(mongo_data)
    mongo_data = remove_mongo_id(mongo_data)
    mongo_data = normalize_currency_field(mongo_data)
    mongo_data = remove_id_field(mongo_data)
    pg_data = extract_from_postgres()
    pg_data = remove_id_field(pg_data)
    all_data = transform(mongo_data + pg_data)
    all_data = remove_currency_field(all_data)
    load_to_warehouse(all_data, 'fact_transactions')

    # Data quality checks
    data_quality_checks('fact_transactions')

if __name__ == '__main__':
    main()
