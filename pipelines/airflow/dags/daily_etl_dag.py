"""
Daily ETL Pipeline DAG
Apache Airflow DAG for daily data processing
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from datetime import datetime, timedelta
import sys
import os

# Add pipeline directory to path
sys.path.append(os.path.join(os.path.dirname(__file__), '../../'))

from pipelines.etl.extract import extract_data
from pipelines.etl.transform import transform_data
from pipelines.etl.load import load_data

default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email': ['admin@example.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'catchup': False
}

dag = DAG(
    'daily_etl_pipeline',
    default_args=default_args,
    description='Daily ETL pipeline for data processing',
    schedule_interval='@daily',  # Run daily at midnight
    max_active_runs=1,
    tags=['etl', 'daily', 'data-pipeline']
)

# Task 1: Extract data
extract_task = PythonOperator(
    task_id='extract_data',
    python_callable=extract_data,
    dag=dag
)

# Task 2: Validate extracted data
validate_extract = BashOperator(
    task_id='validate_extracted_data',
    bash_command='python -m pytest tests/test_extract.py -v',
    dag=dag
)

# Task 3: Transform data
transform_task = PythonOperator(
    task_id='transform_data',
    python_callable=transform_data,
    dag=dag
)

# Task 4: Validate transformed data
validate_transform = BashOperator(
    task_id='validate_transformed_data',
    bash_command='python -m pytest tests/test_transform.py -v',
    dag=dag
)

# Task 5: Run data quality checks
data_quality_check = BashOperator(
    task_id='data_quality_check',
    bash_command='great_expectations checkpoint run data_quality_checkpoint',
    dag=dag
)

# Task 6: Load data to data warehouse
load_task = PythonOperator(
    task_id='load_data',
    python_callable=load_data,
    dag=dag
)

# Task 7: Update data warehouse statistics
update_stats = PostgresOperator(
    task_id='update_warehouse_stats',
    postgres_conn_id='postgres_default',
    sql='ANALYZE transformed_data;',
    dag=dag
)

# Task 8: Send completion notification
notify_completion = BashOperator(
    task_id='notify_completion',
    bash_command='echo "ETL pipeline completed successfully"',
    dag=dag
)

# Define task dependencies
extract_task >> validate_extract >> transform_task >> validate_transform
validate_transform >> data_quality_check >> load_task >> update_stats >> notify_completion

