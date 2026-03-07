"""
DAG: batch_pipeline
Orchestrates the full ELT pipeline:
  1. Check for new data in raw tables
  2. dbt deps
  3. dbt run staging -> test staging
  4. dbt run intermediate -> test intermediate
  5. dbt run marts -> test marts
  6. dbt docs generate
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule

DBT_DIR = "/opt/dbt/batch_pipeline"
DBT_PROFILES = "/opt/dbt"

def dbt_cmd(command):
    return f"cd {DBT_DIR} && dbt {command} --profiles-dir {DBT_PROFILES} --log-path /tmp/dbt_logs"

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(hours=1),
}

with DAG(
    dag_id="batch_pipeline",
    default_args=default_args,
    description="Batch ELT: PostgreSQL raw -> dbt staging -> silver -> gold",
    schedule_interval="0 */6 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["batch", "dbt", "elt"],
) as dag:

    def _check_for_data(**context):
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        hook = PostgresHook(postgres_conn_id="batch_postgres")
        result = hook.get_first("SELECT COUNT(*) FROM raw.file_load_log WHERE status = 'loaded'")
        count = result[0] if result else 0
        context["ti"].xcom_push(key="loaded_files", value=count)
        if count > 0:
            return "dbt_deps"
        return "no_data"

    check_data = BranchPythonOperator(
        task_id="check_for_data",
        python_callable=_check_for_data,
    )

    no_data = EmptyOperator(task_id="no_data")

    dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command=dbt_cmd("deps"),
    )

    run_staging = BashOperator(
        task_id="dbt_run_staging",
        bash_command=dbt_cmd("run --select staging"),
    )

    test_staging = BashOperator(
        task_id="dbt_test_staging",
        bash_command=dbt_cmd("test --select staging"),
    )

    run_intermediate = BashOperator(
        task_id="dbt_run_intermediate",
        bash_command=dbt_cmd("run --select intermediate"),
    )

    test_intermediate = BashOperator(
        task_id="dbt_test_intermediate",
        bash_command=dbt_cmd("test --select intermediate"),
    )

    run_marts = BashOperator(
        task_id="dbt_run_marts",
        bash_command=dbt_cmd("run --select marts"),
    )

    test_marts = BashOperator(
        task_id="dbt_test_marts",
        bash_command=dbt_cmd("test --select marts"),
    )

    generate_docs = BashOperator(
        task_id="dbt_generate_docs",
        bash_command=dbt_cmd("docs generate"),
    )

    pipeline_complete = EmptyOperator(
        task_id="pipeline_complete",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    check_data >> [dbt_deps, no_data]
    dbt_deps >> run_staging >> test_staging
    test_staging >> run_intermediate >> test_intermediate
    test_intermediate >> run_marts >> test_marts
    test_marts >> generate_docs >> pipeline_complete
    no_data >> pipeline_complete
