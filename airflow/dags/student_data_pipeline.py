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
    description='Parallel student data ETL pipeline with dbt',
    schedule_interval='@daily',
    catchup=False,
    tags=['dbt', 'students', 'etl', 'parallel'],
)

# ============================================================================
# HELPER FUNCTIONS
# ============================================================================

def check_oficial_file():
    """Check official students file"""
    import data_quality_checks
    file_path = '/opt/airflow/data/raw/official_student_data_raw.csv'
    return data_quality_checks.check_single_file(file_path, 'Official')

def check_esi_file():
    """Check ESI students file"""
    import data_quality_checks
    file_path = '/opt/airflow/data/raw/esi_student_data_raw.csv'
    return data_quality_checks.check_single_file(file_path, 'ESI')

def check_titp_file():
    """Check TitP students file"""
    import data_quality_checks
    file_path = '/opt/airflow/data/raw/titp_student_data_raw.csv'
    return data_quality_checks.check_single_file(file_path, 'TitP')

def notify_failure(context):
    """Send failure notification"""
    import notifications
    return notifications.send_failure_alert(context)

def notify_success(context):
    """Send success notification"""
    import notifications
    return notifications.send_success_alert(context)

# ============================================================================
# TASK DEFINITIONS
# ============================================================================

start = DummyOperator(task_id='start', dag=dag)

# Parallel data quality checks for each source
check_oficial = PythonOperator(
    task_id='check_oficial_data',
    python_callable=check_oficial_file,
    dag=dag,
)

check_esi = PythonOperator(
    task_id='check_esi_data',
    python_callable=check_esi_file,
    dag=dag,
)

check_titp = PythonOperator(
    task_id='check_titp_data',
    python_callable=check_titp_file,
    dag=dag,
)

# Load seed data (country-continent mapping)
dbt_seed = BashOperator(
    task_id='dbt_seed',
    bash_command='cd /opt/airflow/dbt && dbt seed --profiles-dir .',
    dag=dag,
)

# Parallel staging transformations - one per source
dbt_run_oficial = BashOperator(
    task_id='dbt_run_staging_oficial',
    bash_command='cd /opt/airflow/dbt && dbt run --select stg_oficial_students --profiles-dir .',
    dag=dag,
)

dbt_run_esi = BashOperator(
    task_id='dbt_run_staging_esi',
    bash_command='cd /opt/airflow/dbt && dbt run --select stg_esi_students --profiles-dir .',
    dag=dag,
)

dbt_run_titp = BashOperator(
    task_id='dbt_run_staging_titp',
    bash_command='cd /opt/airflow/dbt && dbt run --select stg_titp_students --profiles-dir .',
    dag=dag,
)

# Wait for all staging to complete before testing
staging_complete = DummyOperator(
    task_id='staging_complete',
    dag=dag,
)

# Test all staging models together
dbt_test_staging = BashOperator(
    task_id='dbt_test_staging',
    bash_command='cd /opt/airflow/dbt && dbt test --select staging --profiles-dir .',
    dag=dag,
)

# Intermediate layer - combines all sources
dbt_run_intermediate = BashOperator(
    task_id='dbt_run_intermediate',
    bash_command='cd /opt/airflow/dbt && dbt run --select intermediate --profiles-dir .',
    dag=dag,
)

# Final marts layer - analytics-ready tables
dbt_run_marts = BashOperator(
    task_id='dbt_run_marts',
    bash_command='cd /opt/airflow/dbt && dbt run --select marts --profiles-dir .',
    dag=dag,
)

# Test marts layer
dbt_test_marts = BashOperator(
    task_id='dbt_test_marts',
    bash_command='cd /opt/airflow/dbt && dbt test --select marts --profiles-dir .',
    dag=dag,
)

# Generate documentation
dbt_docs = BashOperator(
    task_id='dbt_docs_generate',
    bash_command='cd /opt/airflow/dbt && dbt docs generate --profiles-dir .',
    dag=dag,
)

# Success notification
success = PythonOperator(
    task_id='success_notification',
    python_callable=notify_success,
    dag=dag,
)

end = DummyOperator(task_id='end', dag=dag)

# ============================================================================
# PIPELINE DEPENDENCIES - PARALLEL EXECUTION
# ============================================================================

# Phase 1: Parallel data quality checks
start >> [check_oficial, check_esi, check_titp]

# Phase 2: Load seed data after all checks pass
[check_oficial, check_esi, check_titp] >> dbt_seed

# Phase 3: Parallel staging transformations - each source independent
dbt_seed >> [dbt_run_oficial, dbt_run_esi, dbt_run_titp]

# Phase 4: Synchronization point before testing
[dbt_run_oficial, dbt_run_esi, dbt_run_titp] >> staging_complete

# Phase 5: Test all staging models together
staging_complete >> dbt_test_staging

# Phase 6: Sequential processing of combined data
dbt_test_staging >> dbt_run_intermediate >> dbt_run_marts >> dbt_test_marts

# Phase 7: Documentation and notification
dbt_test_marts >> dbt_docs >> success >> end

# Add failure callbacks to all tasks
for task in dag.tasks:
    task.on_failure_callback = notify_failure