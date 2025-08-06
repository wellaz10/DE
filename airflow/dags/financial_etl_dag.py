"""
Financial ETL DAG for combining data from MongoDB and PostgreSQL sources
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.email_operator import EmailOperator
import sys
import os

# Add ETL directory to path so we can import the ETL script
sys.path.append('/opt/airflow/etl')
from etl_pipeline import run_etl_pipeline
from data_quality import DataQualityCheck
from data_governance import DataGovernance

def run_data_quality_checks(**context):
    """Run data quality checks"""
    dq = DataQualityCheck()
    if not dq.run_all_checks():
        raise Exception("Data quality checks failed")
    return "Data quality checks passed"

def apply_data_governance(**context):
    """Apply data governance policies"""
    dg = DataGovernance()
    
    # Track lineage
    dg.track_lineage(
        source_system="ETL_PIPELINE",
        target_table="fact_transactions",
        operation_type="INSERT",
        record_count=context['task_instance'].xcom_pull(task_ids='run_etl_pipeline'),
        batch_id=context['run_id']
    )
    
    # Apply retention policies
    dg.apply_data_retention()
    
    return "Data governance policies applied"

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email': [os.getenv('AIRFLOW__SMTP__SMTP_USER')],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'financial_etl_pipeline',
    default_args=default_args,
    description='Financial ETL pipeline combining MongoDB and PostgreSQL data',
    schedule_interval='*/5 * * * *',  # Run every 5 minutes
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['financial', 'etl'],
)

run_etl = PythonOperator(
    task_id='run_etl_pipeline',
    python_callable=run_etl_pipeline,
    provide_context=True,
    dag=dag
)

run_quality_checks = PythonOperator(
    task_id='run_quality_checks',
    python_callable=run_data_quality_checks,
    provide_context=True,
    dag=dag
)

apply_governance = PythonOperator(
    task_id='apply_governance',
    python_callable=apply_data_governance,
    provide_context=True,
    dag=dag
)

send_success_email = EmailOperator(
    task_id='send_success_email',
    to=[os.getenv('AIRFLOW__SMTP__SMTP_USER')],
    subject='Financial ETL Pipeline Completed Successfully',
    html_content="""
        <h3>ETL Pipeline Completed</h3>
        <p>The financial data warehouse has been updated successfully.</p>
        <p>Data quality checks passed and governance policies applied.</p>
        <p>Check the Airflow UI for detailed logs and metrics.</p>
    """,
    dag=dag
)

# Set task dependencies
run_etl >> run_quality_checks >> apply_governance >> send_success_email
