"""DAG de Airflow para pipeline ETL de datos de estudiantes.

Este pipeline procesa datos de estudiantes de tres fuentes (oficial, ESI, título propio)
y los combina en una tabla de dimensión analítica usando dbt.
"""

from datetime import datetime, timedelta
from typing import Any, Dict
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
    'retries': 1,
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

def check_oficial_file() -> bool:
    """Verifica que el archivo de estudiantes oficiales existe y es válido.

    Returns:
        bool: True si el archivo pasa las validaciones.
    """
    import data_quality_checks
    file_path = '/opt/airflow/data/raw/official_student_raw.csv'
    return data_quality_checks.check_single_file(file_path, 'Official')

def check_esi_file() -> bool:
    """Verifica que el archivo de estudiantes ESI existe y es válido.

    Returns:
        bool: True si el archivo pasa las validaciones.
    """
    import data_quality_checks
    file_path = '/opt/airflow/data/raw/esi_student_raw.csv'
    return data_quality_checks.check_single_file(file_path, 'ESI')

def check_titp_file() -> bool:
    """Verifica que el archivo de estudiantes de título propio existe y es válido.

    Returns:
        bool: True si el archivo pasa las validaciones.
    """
    import data_quality_checks
    file_path = '/opt/airflow/data/raw/titp_student_raw.csv'
    return data_quality_checks.check_single_file(file_path, 'TitP')

def notify_failure(context: Dict[str, Any]) -> None:
    """Envía notificación de fallo del pipeline.

    Args:
        context: Contexto de Airflow con información de la tarea fallida.
    """
    import notifications
    return notifications.send_failure_alert(context)

def notify_success(context: Dict[str, Any]) -> None:
    """Envía notificación de éxito del pipeline.

    Args:
        context: Contexto de Airflow con información de la tarea exitosa.
    """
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
    bash_command='cd /opt/airflow/dbt && dbt seed --profiles-dir . 2>&1',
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

end = DummyOperator(task_id='end', dag=dag)

# ============================================================================
# PIPELINE DEPENDENCIES - PARALLEL EXECUTION
# ============================================================================

# Phase 1: Parallel data quality checks
start >> [check_oficial, check_esi, check_titp]

# Phase 2: Load seed data after all checks pass
[check_oficial, check_esi, check_titp] >> dbt_seed

# Phase 3: Staging transformation - duckdb has a "single-writer" limitation
dbt_seed >> dbt_run_oficial >> dbt_run_esi >> dbt_run_titp

# Phase 4: Synchronization point before testing
dbt_run_titp >> staging_complete

# Phase 5: Test all staging models together
staging_complete >> dbt_test_staging

# Phase 6: Sequential processing of combined data
dbt_test_staging >> dbt_run_intermediate >> dbt_run_marts >> dbt_test_marts

# Phase 7: Documentation and notification
dbt_test_marts >> dbt_docs >> end

# Add failure callbacks to all tasks
for task in dag.tasks:
    task.on_failure_callback = notify_failure