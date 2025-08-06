"""
Test DAG to verify email configuration in Airflow
"""
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email': ['wellingtonrubvuwe@gmail.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'test_email_config',
    default_args=default_args,
    description='Test email configuration',
    schedule_interval=None,  # Manual trigger only
    start_date=datetime(2025, 8, 6),
    catchup=False,
)

def test_task():
    return "Email test successful!"

test = PythonOperator(
    task_id='test_task',
    python_callable=test_task,
    dag=dag,
)

email_task = EmailOperator(
    task_id='send_test_email',
    to=['wellingtonrubvuwe@gmail.com'],
    subject='Airflow Email Test',
    html_content="""
        <h3>Email Configuration Test</h3>
        <p>This is a test email from your Airflow ETL pipeline.</p>
        <p>If you received this, your email configuration is working correctly!</p>
    """,
    dag=dag,
)

test >> email_task
