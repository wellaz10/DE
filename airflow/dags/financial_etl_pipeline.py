"""
Financial ETL Pipeline DAG
"""
import os
import time
import logging
from datetime import datetime, timedelta
import psycopg2
import pandas as pd
from airflow import DAG, Dataset
from airflow.operators.python import PythonOperator
# Adding more specific imports for dataset functionality
from airflow.datasets import Dataset as DatasetV2

# Define datasets with file-based URIs for better compatibility
mongodb_dataset = Dataset("file:///opt/airflow/data/financial_etl/mongodb_data.json")
postgres_dataset = Dataset("file:///opt/airflow/data/financial_etl/postgres_data.json")
transformed_dataset = Dataset("file:///opt/airflow/data/financial_etl/transformed_data.json")
warehouse_dataset = Dataset("file:///opt/airflow/data/financial_etl/warehouse_data.json")

# Set up logging
log_dir = '/opt/airflow/logs/etl_pipeline'
os.makedirs(log_dir, exist_ok=True)
log_file = os.path.join(log_dir, 'etl_pipeline.log')

logger = logging.getLogger('etl_pipeline')
logger.setLevel(logging.DEBUG)

# File handler for detailed debug logs
file_handler = logging.FileHandler(log_file)
file_handler.setLevel(logging.DEBUG)
file_formatter = logging.Formatter(
    '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
file_handler.setFormatter(file_formatter)
logger.addHandler(file_handler)

# Console handler for important messages
console_handler = logging.StreamHandler()
console_handler.setLevel(logging.INFO)
console_formatter = logging.Formatter(
    '%(levelname)s - %(message)s'
)
console_handler.setFormatter(console_formatter)
logger.addHandler(console_handler)

# Handle imports for ETL module
try:
    import etl.etl_pipeline as etl
except ImportError:
    try:
        import sys
        from pathlib import Path
        # Add parent directory to Python path
        dag_dir = Path(__file__).parent
        etl_dir = dag_dir.parent / 'etl'
        if etl_dir.exists():
            sys.path.append(str(etl_dir))
            import etl_pipeline as etl
        else:
            raise ImportError(f"ETL directory not found at {etl_dir}")
    except Exception as e:
        raise ImportError(f"Failed to import ETL module: {str(e)}")

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 8, 6),
    'email_on_failure': True,
    'email_on_retry': True,
    'retries': 3,  # Increased retries
    'retry_delay': timedelta(seconds=30),  # Shorter retry delay
    'retry_exponential_backoff': True,  # Add exponential backoff
    'max_retry_delay': timedelta(minutes=10),
    'execution_timeout': timedelta(minutes=30)  # Add timeout
}

def extract_mongodb_task(**context):
    """Extract data from MongoDB"""
    task_instance = context['task_instance']
    task_id = task_instance.task_id
    dag_id = task_instance.dag_id
    execution_date = task_instance.execution_date
    
    logger.info(f"Starting task {task_id} for DAG {dag_id} at {execution_date}")
    logger.debug(f"Task context: {context}")
    
    max_retries = 3
    retry_delay = 5
    
    for attempt in range(max_retries):
        try:
            logger.info(f"Starting MongoDB extraction (attempt {attempt + 1}/{max_retries})")
            data = etl.extract_from_mongodb()
            
            if not data:
                logger.warning("No data returned from MongoDB")
                if attempt < max_retries - 1:
                    logger.info(f"Retrying in {retry_delay} seconds...")
                    time.sleep(retry_delay)
                    continue
                raise ValueError("No data returned from MongoDB after all attempts")
            
            logger.info(f"Successfully extracted {len(data)} records from MongoDB")
            logger.debug(f"Sample data (first record): {next(iter(data), {})}")
            
            # Update MongoDB dataset to mark it as changed
            mongodb_dataset.update()
            logger.info(f"Updated MongoDB dataset: {mongodb_dataset.uri}")
            
            context['task_instance'].xcom_push(key='mongodb_data', value=data)
            return data
            
        except Exception as e:
            logger.error(f"Attempt {attempt + 1} failed: {str(e)}")
            logger.error(f"Error type: {type(e).__name__}")
            logger.debug(f"Error details:", exc_info=True)
            
            if attempt < max_retries - 1:
                logger.info(f"Retrying in {retry_delay} seconds...")
                time.sleep(retry_delay)
            else:
                logger.error("All retry attempts failed")
                raise

def extract_postgres_task(**context):
    """Extract data from PostgreSQL"""
    task_instance = context['task_instance']
    task_id = task_instance.task_id
    dag_id = task_instance.dag_id
    execution_date = task_instance.execution_date
    
    logger.info(f"Starting task {task_id} for DAG {dag_id} at {execution_date}")
    
    max_retries = 3
    retry_delay = 5
    last_error = None
    
    for attempt in range(max_retries):
        try:
            logger.info(f"Starting PostgreSQL extraction (attempt {attempt + 1}/{max_retries})")
            data = etl.extract_from_postgres()
            
            if not data:
                logger.warning("No data returned from PostgreSQL")
                if attempt < max_retries - 1:
                    logger.info(f"Retrying in {retry_delay} seconds...")
                    time.sleep(retry_delay)
                    continue
                raise ValueError("No data returned from PostgreSQL after all attempts")
            
            logger.info(f"Successfully extracted {len(data)} records from PostgreSQL")
            logger.debug(f"Sample data (first record): {next(iter(data), {})}")
            
            # Update PostgreSQL dataset to mark it as changed
            postgres_dataset.update()
            logger.info(f"Updated PostgreSQL dataset: {postgres_dataset.uri}")
            
            context['task_instance'].xcom_push(key='postgres_data', value=data)
            return data
            
        except Exception as e:
            last_error = e
            logger.error(f"Attempt {attempt + 1} failed: {str(e)}")
            logger.error(f"Error type: {type(e).__name__}")
            logger.debug("Error details:", exc_info=True)
            
            if attempt < max_retries - 1:
                logger.info(f"Retrying in {retry_delay} seconds...")
                time.sleep(retry_delay)
                retry_delay *= 2  # Exponential backoff
            else:
                logger.error(f"All retry attempts failed. Last error: {str(last_error)}")
                raise last_error

def transform_task(**context):
    """Transform extracted data"""
    task_instance = context['task_instance']
    task_id = task_instance.task_id
    dag_id = task_instance.dag_id
    execution_date = task_instance.execution_date
    
    logger.info(f"Starting task {task_id} for DAG {dag_id} at {execution_date}")
    
    try:
        logger.info("Starting data transformation...")
        ti = context['task_instance']
        
        # Get MongoDB data
        mongo_data = ti.xcom_pull(task_ids='extract_mongodb')
        if mongo_data is None:
            logger.error("No data received from MongoDB task")
            raise ValueError("No data received from MongoDB task")
        logger.info(f"Received {len(mongo_data)} records from MongoDB")
        logger.debug(f"MongoDB data sample (first record): {next(iter(mongo_data), {})}")
        
        # Get PostgreSQL data
        postgres_data = ti.xcom_pull(task_ids='extract_postgres')
        if postgres_data is None:
            logger.error("No data received from PostgreSQL task")
            raise ValueError("No data received from PostgreSQL task")
        logger.info(f"Received {len(postgres_data)} records from PostgreSQL")
        logger.debug(f"PostgreSQL data sample (first record): {next(iter(postgres_data), {})}")
        
        # Transform data
        transformed_data = etl.transform_data(mongo_data, postgres_data)
        if not transformed_data:
            logger.error("Transformation resulted in empty dataset")
            raise ValueError("Transformation resulted in empty dataset")
        logger.info(f"Successfully transformed {len(transformed_data)} records")
        logger.debug(f"Transformed data sample (first record): {next(iter(transformed_data), {})}")
        
        # Update transformed dataset to mark it as changed
        transformed_dataset.update()
        logger.info(f"Updated transformed dataset: {transformed_dataset.uri}")
        
        ti.xcom_push(key='transformed_data', value=transformed_data)
        return transformed_data
    except Exception as e:
        logger.error(f"Failed to transform data: {str(e)}")
        logger.error(f"Error type: {type(e).__name__}")
        logger.debug("Error details:", exc_info=True)
        raise

def load_task(**context):
    """Load data to warehouse"""
    task_instance = context['task_instance']
    task_id = task_instance.task_id
    dag_id = task_instance.dag_id
    execution_date = task_instance.execution_date
    
    logger.info(f"Starting task {task_id} for DAG {dag_id} at {execution_date}")
    
    try:
        logger.info("Starting data load to warehouse...")
        ti = context['task_instance']
        
        # Get transformed data
        transformed_data = ti.xcom_pull(task_ids='transform')
        if transformed_data is None:
            logger.error("No data received from transform task")
            raise ValueError("No data received from transform task")
        logger.info(f"Received {len(transformed_data)} records to load")
        logger.debug(f"Data to load sample (first record): {next(iter(transformed_data), {})}")
        
        # Load data
        etl.load_to_warehouse(transformed_data)
        logger.info(f"Successfully loaded {len(transformed_data)} records to warehouse")
        
        # Update warehouse dataset to mark it as changed
        warehouse_dataset.update()
        logger.info(f"Updated warehouse dataset: {warehouse_dataset.uri}")
        
        return f"Loaded {len(transformed_data)} records"
    except Exception as e:
        logger.error(f"Failed to load data to warehouse: {str(e)}")
        logger.error(f"Error type: {type(e).__name__}")
        logger.debug("Error details:", exc_info=True)
        raise
        print(f"Error type: {type(e).__name__}")
        raise

def quality_check_task(**context):
    """Run data quality checks"""
    task_instance = context['task_instance']
    task_id = task_instance.task_id
    dag_id = task_instance.dag_id
    execution_date = task_instance.execution_date
    
    logger.info(f"Starting task {task_id} for DAG {dag_id} at {execution_date}")
    
    max_retries = 3
    retry_delay = 5
    conn = None
    cursor = None
    
    try:
        for attempt in range(max_retries):
            try:
                logger.info(f"Starting data quality checks (attempt {attempt + 1}/{max_retries})")
                
                # Test connection first
                logger.info("Establishing connection to warehouse database...")
                conn = psycopg2.connect(
                    dbname='financial_warehouse',
                    user='postgres',
                    password='postgres',
                    host='postgres_warehouse',
                    port=5432
                )
                cursor = conn.cursor()
                
                # Simple test query
                cursor.execute("SELECT 1")
                cursor.fetchone()
                logger.info("Successfully connected to warehouse database")
                
                # Verify table exists first
                logger.info("Verifying fact_transactions table exists...")
                cursor.execute("""
                    SELECT EXISTS (
                        SELECT FROM information_schema.tables 
                        WHERE table_schema = 'public'
                        AND table_name = 'fact_transactions'
                    );
                """)
                if not cursor.fetchone()[0]:
                    logger.error("fact_transactions table does not exist in the warehouse")
                    raise ValueError("fact_transactions table does not exist in the warehouse")
                
                logger.info("Running data quality checks...")
                checks = [
                    {
                        'name': 'null_check',
                        'query': """
                            SELECT COUNT(*) 
                            FROM fact_transactions 
                            WHERE transaction_id IS NULL 
                            OR account_id IS NULL
                        """,
                        'expected': 0
                    },
                    {
                        'name': 'amount_check',
                        'query': """
                            SELECT COUNT(*) 
                            FROM fact_transactions 
                            WHERE amount <= 0
                        """,
                        'expected': 0
                    }
                ]
                
                for check in checks:
                    cursor.execute(check['query'])
                    result = cursor.fetchone()[0]
                    passed = result == check['expected']
                    if passed:
                        logger.info(f"Quality check '{check['name']}' PASSED")
                    else:
                        logger.error(f"Quality check '{check['name']}' FAILED")
                        logger.error(f"Expected {check['expected']}, got {result}")
                        raise ValueError(f"Quality check failed: {check['name']}, expected {check['expected']}, got {result}")
                
                logger.info("All quality checks passed successfully")
                return "Quality checks passed"
                
            except Exception as e:
                logger.error(f"Attempt {attempt + 1} failed: {str(e)}")
                logger.error(f"Error type: {type(e).__name__}")
                logger.debug("Error details:", exc_info=True)
                
                if attempt < max_retries - 1:
                    logger.info(f"Retrying in {retry_delay} seconds...")
                    time.sleep(retry_delay)
                    continue
                raise
    finally:
        if cursor:
            logger.debug("Closing database cursor")
            cursor.close()
        if conn:
            logger.debug("Closing database connection")
            conn.close()

# Create DAG
with DAG(
    dag_id='financial_etl_pipeline',
    default_args=default_args,
    description='ETL pipeline for financial data',
    schedule='@daily',  # Using schedule instead of schedule_interval
    catchup=False,
    tags=['financial', 'etl', 'pipeline']
) as dag:
    
    # Extract tasks
    extract_mongodb = PythonOperator(
        task_id='extract_mongodb',
        python_callable=extract_mongodb_task,
        outlets=[mongodb_dataset]  # This task produces MongoDB data
    )
    
    extract_postgres = PythonOperator(
        task_id='extract_postgres',
        python_callable=extract_postgres_task,
        outlets=[postgres_dataset]  # This task produces PostgreSQL data
    )
    
    # Transform task
    transform = PythonOperator(
        task_id='transform',
        python_callable=transform_task,
        inlets=[mongodb_dataset, postgres_dataset],  # This task consumes both datasets
        outlets=[transformed_dataset]  # Produces transformed data
    )
    
    # Load task
    load = PythonOperator(
        task_id='load',
        python_callable=load_task,
        inlets=[transformed_dataset],  # Consumes transformed data
        outlets=[warehouse_dataset]  # Produces warehouse data
    )
    
    # Quality check task
    quality_check = PythonOperator(
        task_id='quality_check',
        python_callable=quality_check_task,
        inlets=[warehouse_dataset]  # Consumes warehouse data
    )
    
    # Set dependencies
    [extract_mongodb, extract_postgres] >> transform >> load >> quality_check




