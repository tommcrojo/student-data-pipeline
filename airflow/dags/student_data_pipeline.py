from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator
import sys
import os

# Add scripts to path
sys.path.append('/opt/airflow/scripts')

default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'student_data_pipeline',
    default_args=default_args,
    description='Student data ETL pipeline with dbt',
    schedule_interval='@daily',
    catchup=False,
    tags=['dbt', 'students', 'etl'],
)

def check_data_quality():
    """Run data quality checks"""
    import data_quality_checks
    return data_quality_checks.run_raw_data_checks()

def notify_failure(context):
    """Send failure notification"""
    import notifications
    return notifications.send_failure_alert(context)

def notify_success(context):
    """Send success notification"""
    import notifications
    return notifications.send_success_alert(context)

# Tasks
start = DummyOperator(task_id='start', dag=dag)

check_data = PythonOperator(
    task_id='check_data_quality',
    python_callable=check_data_quality,
    dag=dag,
)

dbt_seed = BashOperator(
    task_id='dbt_seed',
    bash_command='cd /opt/airflow/dbt && dbt seed --profiles-dir .',
    dag=dag,
)

dbt_run_staging = BashOperator(
    task_id='dbt_run_staging',
    bash_command='cd /opt/airflow/dbt && dbt run --select staging --profiles-dir .',
    dag=dag,
)

dbt_test_staging = BashOperator(
    task_id='dbt_test_staging',
    bash_command='cd /opt/airflow/dbt && dbt test --select staging --profiles-dir .',
    dag=dag,
)

dbt_run_intermediate = BashOperator(
    task_id='dbt_run_intermediate',
    bash_command='cd /opt/airflow/dbt && dbt run --select intermediate --profiles-dir .',
    dag=dag,
)

dbt_run_marts = BashOperator(
    task_id='dbt_run_marts',
    bash_command='cd /opt/airflow/dbt && dbt run --select marts --profiles-dir .',
    dag=dag,
)

dbt_test_marts = BashOperator(
    task_id='dbt_test_marts',
    bash_command='cd /opt/airflow/dbt && dbt test --select marts --profiles-dir .',
    dag=dag,
)

dbt_docs = BashOperator(
    task_id='dbt_docs_generate',
    bash_command='cd /opt/airflow/dbt && dbt docs generate --profiles-dir .',
    dag=dag,
)

success = PythonOperator(
    task_id='success_notification',
    python_callable=notify_success,
    dag=dag,
)

end = DummyOperator(task_id='end', dag=dag)

# Dependencies
start >> check_data >> dbt_seed >> dbt_run_staging >> dbt_test_staging
dbt_test_staging >> dbt_run_intermediate >> dbt_run_marts >> dbt_test_marts
dbt_test_marts >> dbt_docs >> success >> end

# Failure callbacks
for task in dag.tasks:
    task.on_failure_callback = notify_failure
