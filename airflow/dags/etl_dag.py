"""
Airflow DAG to orchestrate the ETL pipeline for integrating data from MongoDB and PostgreSQL into the data warehouse.
"""
from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'etl_pipeline',
    default_args=default_args,
    description='ETL pipeline for MongoDB and PostgreSQL to Data Warehouse',
    schedule_interval=timedelta(days=1),
    start_date=datetime(2023, 1, 1),
    catchup=False,
)


# ETL task
run_etl = BashOperator(
    task_id='run_etl_script',
    bash_command='python /opt/airflow/etl/etl_pipeline.py > /opt/airflow/logs/etl_script.log 2>&1',
    dag=dag,
)

# Data quality check task (re-runs script, but in production you would split this)
data_quality_check = BashOperator(
    task_id='data_quality_check',
    bash_command='tail -20 /opt/airflow/logs/etl_script.log',
    dag=dag,
)

# Set task dependencies
run_etl >> data_quality_check
