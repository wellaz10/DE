"""
ETL functions for financial data pipeline
"""
import os
import pymongo
import psycopg2
from bson import json_util
import json
import pandas as pd
from decimal import Decimal
from typing import List, Dict, Any

def get_mongo_client():
    """Get MongoDB client"""
    return pymongo.MongoClient(
        host='mongodb',
        port=27017,
        username='admin',
        password='admin123'
    )

def get_postgres_conn():
    """Get PostgreSQL connection"""
    return psycopg2.connect(
        dbname='financial_source',
        user=os.getenv('POSTGRES_USER'),
        password=os.getenv('POSTGRES_PASSWORD'),
        host='postgres_source',
        port=5432
    )

def get_warehouse_conn():
    """Get data warehouse connection"""
    return psycopg2.connect(
        dbname='financial_warehouse',
        user=os.getenv('POSTGRES_USER'),
        password=os.getenv('POSTGRES_PASSWORD'),
        host='postgres_warehouse',
        port=5432
    )

def extract_from_mongo() -> List[Dict[str, Any]]:
    """Extract financial data from MongoDB"""
    client = get_mongo_client()
    db = client.financial_docs
    collection = db.transactions
    
    # Convert cursor to list of dictionaries
    data = list(collection.find())
    
    # Convert MongoDB documents to JSON-serializable format
    return json.loads(json_util.dumps(data))

def extract_from_postgres() -> List[Dict[str, Any]]:
    """Extract financial data from PostgreSQL"""
    conn = get_postgres_conn()
    cursor = conn.cursor()
    
    query = """
        SELECT 
            id, 
            transaction_date, 
            amount, 
            currency,
            transaction_type,
            status,
            customer_id
        FROM transactions;
    """
    
    cursor.execute(query)
    columns = [desc[0] for desc in cursor.description]
    results = cursor.fetchall()
    
    # Convert to list of dictionaries
    data = [dict(zip(columns, row)) for row in results]
    
    cursor.close()
    conn.close()
    
    return data

def convert_objectids(data: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Convert MongoDB ObjectIds to strings"""
    return json.loads(json_util.dumps(data))

def remove_mongo_id(data: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Remove MongoDB's _id field"""
    for record in data:
        if '_id' in record:
            del record['_id']
    return data

def remove_id_field(data: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Remove id field"""
    for record in data:
        if 'id' in record:
            del record['id']
    return data

def transform_data(mongo_data: List[Dict[str, Any]], postgres_data: List[Dict[str, Any]]) -> Dict[str, pd.DataFrame]:
    """Transform and combine data from both sources into dimension and fact tables"""
    # Convert both datasets to pandas DataFrames
    mongo_df = pd.DataFrame(mongo_data)
    postgres_df = pd.DataFrame(postgres_data)
    
    # Clean and standardize column names
    mongo_df.columns = [col.lower() for col in mongo_df.columns]
    postgres_df.columns = [col.lower() for col in postgres_df.columns]
    
    # Combine data from both sources
    combined_df = pd.concat([mongo_df, postgres_df], ignore_index=True)
    combined_df['transaction_date'] = pd.to_datetime(combined_df['transaction_date'])
    
    # Create dimension tables
    # Time dimension
    time_df = pd.DataFrame({
        'date_actual': combined_df['transaction_date'].dt.date.unique()
    })
    time_df['year'] = pd.to_datetime(time_df['date_actual']).dt.year
    time_df['quarter'] = pd.to_datetime(time_df['date_actual']).dt.quarter
    time_df['month'] = pd.to_datetime(time_df['date_actual']).dt.month
    time_df['day'] = pd.to_datetime(time_df['date_actual']).dt.day
    time_df['day_of_week'] = pd.to_datetime(time_df['date_actual']).dt.dayofweek
    time_df['day_name'] = pd.to_datetime(time_df['date_actual']).dt.day_name()
    time_df['month_name'] = pd.to_datetime(time_df['date_actual']).dt.month_name()
    time_df['quarter_name'] = 'Q' + time_df['quarter'].astype(str)
    time_df['weekend_flag'] = time_df['day_of_week'].isin([5, 6])
    
    # Customer dimension
    customer_df = pd.DataFrame({
        'customer_id': combined_df['customer_id'].unique()
    })
    customer_df['customer_name'] = None  # To be populated from customer data
    customer_df['customer_email'] = None
    customer_df['customer_country'] = None
    customer_df['customer_region'] = None
    customer_df['customer_segment'] = 'STANDARD'  # Default segment
    customer_df['created_date'] = pd.Timestamp.now()
    customer_df['modified_date'] = pd.Timestamp.now()
    
    # Transaction Type dimension
    transaction_type_df = pd.DataFrame({
        'transaction_type_code': combined_df['transaction_type'].unique()
    })
    transaction_type_df['transaction_type_name'] = transaction_type_df['transaction_type_code']
    transaction_type_df['transaction_category'] = None
    transaction_type_df['risk_level'] = 'MEDIUM'  # Default risk level
    transaction_type_df['created_date'] = pd.Timestamp.now()
    transaction_type_df['modified_date'] = pd.Timestamp.now()
    
    # Currency dimension
    currency_df = pd.DataFrame({
        'currency_code': combined_df['currency'].unique()
    })
    currency_df['currency_name'] = currency_df['currency_code']
    currency_df['exchange_rate'] = 1.0  # Default exchange rate
    currency_df['rate_date'] = pd.Timestamp.now().date()
    currency_df['created_date'] = pd.Timestamp.now()
    currency_df['modified_date'] = pd.Timestamp.now()
    
    # Status dimension
    status_df = pd.DataFrame({
        'status_code': combined_df['status'].unique()
    })
    status_df['status_name'] = status_df['status_code']
    status_df['status_description'] = None
    status_df['is_final'] = status_df['status_code'].isin(['COMPLETED', 'FAILED', 'REJECTED'])
    status_df['created_date'] = pd.Timestamp.now()
    status_df['modified_date'] = pd.Timestamp.now()
    
    return {
        'time': time_df,
        'customer': customer_df,
        'transaction_type': transaction_type_df,
        'currency': currency_df,
        'status': status_df,
        'transactions': combined_df
    }

def load_to_warehouse(data: Dict[str, pd.DataFrame]) -> None:
    """Load transformed data to the warehouse using star schema"""
    conn = get_warehouse_conn()
    cursor = conn.cursor()
    
    try:
        # Read and execute schema creation SQL
        with open('/opt/airflow/sql/create_warehouse_schema.sql', 'r') as f:
            create_schema_sql = f.read()
            cursor.execute(create_schema_sql)
        
        # Load dimension tables first
        print("Loading time dimension...")
        for _, row in data['time'].iterrows():
            cursor.execute("""
                INSERT INTO dim_time (
                    date_actual, year, quarter, month, day,
                    day_of_week, day_name, month_name,
                    quarter_name, weekend_flag
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (date_actual) DO NOTHING
                RETURNING time_key
            """, (
                row['date_actual'], row['year'], row['quarter'],
                row['month'], row['day'], row['day_of_week'],
                row['day_name'], row['month_name'],
                row['quarter_name'], row['weekend_flag']
            ))
        
        print("Loading customer dimension...")
        for _, row in data['customer'].iterrows():
            cursor.execute("""
                INSERT INTO dim_customer (
                    customer_id, customer_name, customer_email,
                    customer_country, customer_region,
                    customer_segment, created_date, modified_date
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (customer_id) DO NOTHING
                RETURNING customer_key
            """, (
                row['customer_id'], row['customer_name'],
                row['customer_email'], row['customer_country'],
                row['customer_region'], row['customer_segment'],
                row['created_date'], row['modified_date']
            ))
        
        print("Loading transaction type dimension...")
        for _, row in data['transaction_type'].iterrows():
            cursor.execute("""
                INSERT INTO dim_transaction_type (
                    transaction_type_code, transaction_type_name,
                    transaction_category, risk_level,
                    created_date, modified_date
                ) VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (transaction_type_code) DO NOTHING
                RETURNING transaction_type_key
            """, (
                row['transaction_type_code'], row['transaction_type_name'],
                row['transaction_category'], row['risk_level'],
                row['created_date'], row['modified_date']
            ))
        
        print("Loading currency dimension...")
        for _, row in data['currency'].iterrows():
            cursor.execute("""
                INSERT INTO dim_currency (
                    currency_code, currency_name, exchange_rate,
                    rate_date, created_date, modified_date
                ) VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (currency_code) DO NOTHING
                RETURNING currency_key
            """, (
                row['currency_code'], row['currency_name'],
                row['exchange_rate'], row['rate_date'],
                row['created_date'], row['modified_date']
            ))
        
        print("Loading status dimension...")
        for _, row in data['status'].iterrows():
            cursor.execute("""
                INSERT INTO dim_status (
                    status_code, status_name, status_description,
                    is_final, created_date, modified_date
                ) VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (status_code) DO NOTHING
                RETURNING status_key
            """, (
                row['status_code'], row['status_name'],
                row['status_description'], row['is_final'],
                row['created_date'], row['modified_date']
            ))
        
        # Load fact table
        print("Loading fact transactions...")
        for _, row in data['transactions'].iterrows():
            # Get dimension keys
            cursor.execute("SELECT time_key FROM dim_time WHERE date_actual = %s",
                         (row['transaction_date'].date(),))
            time_key = cursor.fetchone()[0]
            
            cursor.execute("SELECT customer_key FROM dim_customer WHERE customer_id = %s",
                         (str(row['customer_id']),))
            customer_key = cursor.fetchone()[0]
            
            cursor.execute("SELECT transaction_type_key FROM dim_transaction_type WHERE transaction_type_code = %s",
                         (row['transaction_type'],))
            transaction_type_key = cursor.fetchone()[0]
            
            cursor.execute("SELECT currency_key FROM dim_currency WHERE currency_code = %s",
                         (row['currency'],))
            currency_key = cursor.fetchone()[0]
            
            cursor.execute("SELECT status_key FROM dim_status WHERE status_code = %s",
                         (row['status'],))
            status_key = cursor.fetchone()[0]
            
            # Insert into fact table
            cursor.execute("""
                INSERT INTO fact_transactions (
                    time_key, customer_key, transaction_type_key,
                    currency_key, status_key, transaction_amount,
                    transaction_amount_usd, transaction_date,
                    source_system, created_date, modified_date
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, (
                time_key, customer_key, transaction_type_key,
                currency_key, status_key, row['amount'],
                row['amount'],  # Using same amount for USD (should be converted)
                row['transaction_date'], row['data_source'],
                pd.Timestamp.now(), pd.Timestamp.now()
            ))
        
        conn.commit()
        print("Successfully loaded all data into the warehouse")
        
    except Exception as e:
        conn.rollback()
        raise e
    
    finally:
        cursor.close()
        conn.close()

def run_etl_pipeline():
    """Run the complete ETL pipeline"""
    try:
        # Extract
        print("Extracting data from MongoDB...")
        mongo_data = extract_from_mongo()
        mongo_data = convert_objectids(mongo_data)
        mongo_data = remove_mongo_id(mongo_data)
        
        print("Extracting data from PostgreSQL...")
        postgres_data = extract_from_postgres()
        postgres_data = remove_id_field(postgres_data)
        
        # Transform
        print("Transforming data...")
        transformed_data = transform_data(mongo_data, postgres_data)
        
        # Load
        print("Loading data to warehouse...")
        load_to_warehouse(transformed_data)
        
        print("ETL pipeline completed successfully!")
        return True
    except Exception as e:
        print(f"Error in ETL pipeline: {str(e)}")
        raise e

if __name__ == "__main__":
    run_etl_pipeline()

def normalize_currency_field(data: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Normalize currency field names"""
    for record in data:
        if 'currency_code' in record:
            record['currency'] = record['currency_code']
            del record['currency_code']
    return data

def remove_currency_field(data: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Remove currency field after transformation"""
    for record in data:
        if 'currency' in record:
            del record['currency']
    return data

def transform(data: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Transform the data"""
    df = pd.DataFrame(data)
    
    # Convert dates to datetime
    df['transaction_date'] = pd.to_datetime(df['transaction_date'])
    
    # Convert amounts to USD (simplified - using fixed rates)
    conversion_rates = {
        'USD': 1.0,
        'EUR': 1.1,
        'GBP': 1.3,
        'JPY': 0.0091
    }
    
    df['amount_usd'] = df.apply(
        lambda row: float(row['amount']) * conversion_rates.get(row['currency'], 1.0),
        axis=1
    )
    
    # Add calculated fields
    df['year'] = df['transaction_date'].dt.year
    df['month'] = df['transaction_date'].dt.month
    df['day'] = df['transaction_date'].dt.day
    df['day_of_week'] = df['transaction_date'].dt.dayofweek
    
    return df.to_dict('records')

def load_to_warehouse(data: List[Dict[str, Any]], table_name: str):
    """Load data into the warehouse"""
    if not data:
        return
    
    conn = get_warehouse_conn()
    cursor = conn.cursor()
    
    # Get column names from first record
    columns = list(data[0].keys())
    
    # Create placeholders for SQL query
    placeholders = ','.join(['%s'] * len(columns))
    column_names = ','.join(columns)
    
    # Create SQL insert statement
    sql = f"INSERT INTO {table_name} ({column_names}) VALUES ({placeholders})"
    
    # Convert data to list of tuples for executemany
    values = [[record[column] for column in columns] for record in data]
    
    cursor.executemany(sql, values)
    conn.commit()
    
    cursor.close()
    conn.close()

def data_quality_checks(table_name: str):
    """Perform data quality checks"""
    conn = get_warehouse_conn()
    cursor = conn.cursor()
    
    # Check 1: No NULL amounts
    cursor.execute(f"SELECT COUNT(*) FROM {table_name} WHERE amount_usd IS NULL")
    null_amounts = cursor.fetchone()[0]
    if null_amounts > 0:
        raise ValueError(f"Found {null_amounts} records with NULL amounts")
    
    # Check 2: No future dates
    cursor.execute(f"""
        SELECT COUNT(*) 
        FROM {table_name} 
        WHERE transaction_date > CURRENT_DATE
    """)
    future_dates = cursor.fetchone()[0]
    if future_dates > 0:
        raise ValueError(f"Found {future_dates} records with future dates")
    
    # Check 3: All amounts are positive
    cursor.execute(f"SELECT COUNT(*) FROM {table_name} WHERE amount_usd <= 0")
    invalid_amounts = cursor.fetchone()[0]
    if invalid_amounts > 0:
        raise ValueError(f"Found {invalid_amounts} records with non-positive amounts")
    
    cursor.close()
    conn.close()
