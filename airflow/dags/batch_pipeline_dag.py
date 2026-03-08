"""
DAG: batch_pipeline
Full automated pipeline:
  1. Check for data in PostgreSQL
  2. Export raw tables to seed CSVs
  3. dbt seed (load into Databricks)
  4. dbt run staging -> silver -> gold
  5. dbt snapshot (SCD Type 2)
  6. dbt test + docs
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule

DBT_DIR = "/opt/dbt/batch_pipeline"
DBT_PROFILES = "/opt/dbt"

def dbt_databricks_cmd(command):
    return f"cd {DBT_DIR} && dbt {command} --profiles-dir {DBT_PROFILES} --target databricks --log-path /tmp/dbt_logs"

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
    description="Full ELT: PostgreSQL -> Databricks with SCD Type 2 snapshots",
    schedule_interval="0 */6 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["batch", "dbt", "elt", "databricks"],
) as dag:

    def _check_for_data(**context):
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        hook = PostgresHook(postgres_conn_id="batch_postgres")
        result = hook.get_first("SELECT COUNT(*) FROM raw.file_load_log WHERE status = 'loaded'")
        count = result[0] if result else 0
        if count > 0:
            return "export_seeds"
        return "no_data"

    check_data = BranchPythonOperator(
        task_id="check_for_data",
        python_callable=_check_for_data,
    )

    no_data = EmptyOperator(task_id="no_data")

    def _export_seeds():
        import sys
        sys.path.insert(0, "/opt/scripts")
        from export_seeds import export_seeds
        export_seeds()

    export_seeds_task = PythonOperator(
        task_id="export_seeds",
        python_callable=_export_seeds,
    )

    dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command=dbt_databricks_cmd("deps"),
    )

    dbt_seed = BashOperator(
        task_id="dbt_seed",
        bash_command=dbt_databricks_cmd("seed --full-refresh"),
    )

    run_staging = BashOperator(
        task_id="dbt_run_staging",
        bash_command=dbt_databricks_cmd("run --select staging"),
    )

    test_staging = BashOperator(
        task_id="dbt_test_staging",
        bash_command=dbt_databricks_cmd("test --select staging"),
    )

    # Snapshots run after staging (needs clean data)
    run_snapshots = BashOperator(
        task_id="dbt_snapshot",
        bash_command=dbt_databricks_cmd("snapshot"),
    )

    run_intermediate = BashOperator(
        task_id="dbt_run_intermediate",
        bash_command=dbt_databricks_cmd("run --select intermediate"),
    )

    test_intermediate = BashOperator(
        task_id="dbt_test_intermediate",
        bash_command=dbt_databricks_cmd("test --select intermediate"),
    )

    run_marts = BashOperator(
        task_id="dbt_run_marts",
        bash_command=dbt_databricks_cmd("run --select marts"),
    )

    test_marts = BashOperator(
        task_id="dbt_test_marts",
        bash_command=dbt_databricks_cmd("test --select marts"),
    )

    generate_docs = BashOperator(
        task_id="dbt_generate_docs",
        bash_command=dbt_databricks_cmd("docs generate"),
    )

    pipeline_complete = EmptyOperator(
        task_id="pipeline_complete",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # Dependencies
    check_data >> [export_seeds_task, no_data]
    export_seeds_task >> dbt_deps >> dbt_seed
    dbt_seed >> run_staging >> test_staging
    test_staging >> run_snapshots
    test_staging >> run_intermediate >> test_intermediate
    test_intermediate >> run_marts >> test_marts
    [run_snapshots, test_marts] >> generate_docs >> pipeline_complete
    no_data >> pipeline_complete
