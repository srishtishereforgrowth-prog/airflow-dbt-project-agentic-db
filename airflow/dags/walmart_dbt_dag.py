from __future__ import annotations

import pendulum

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag

DBT = "/opt/airflow/dbt_venv/bin/dbt"
DBT_PROJECT = "/opt/airflow/walmart_project"
DBT_ARGS = (
    f"--project-dir {DBT_PROJECT} "
    f"--profiles-dir {DBT_PROJECT} "
    "--target job "
    "--target-path /tmp/walmart-dbt-target "
    "--log-path /tmp/walmart-dbt-logs"
)

@dag(
    dag_id="walmart_dbt_silver",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "walmart-data-engineering", "retries": 0},
    tags=["walmart", "dbt", "silver"],
)
def walmart_dbt_silver():
    source_freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command=f"set -euo pipefail\n{DBT} source freshness {DBT_ARGS}",
    )
    silver_models = BashOperator(
        task_id="dbt_silver_models",
        bash_command=(
            f"set -euo pipefail\n{DBT} run {DBT_ARGS} "
            "--select path:models/silver"
        ),
    )
    silver_tests = BashOperator(
        task_id="dbt_silver_tests",
        bash_command=(
            f"set -euo pipefail\n{DBT} test {DBT_ARGS} "
            "--select path:models/silver source:walmart_bronze.*"
        ),
    )
    source_freshness >> silver_models >> silver_tests


@dag(
    dag_id="walmart_dbt_gold",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "walmart-data-engineering", "retries": 0},
    tags=["walmart", "dbt", "gold"],
)
def walmart_dbt_gold():
    obt = BashOperator(
        task_id="dbt_analytical_obt",
        bash_command=(
            f"set -euo pipefail\n{DBT} run {DBT_ARGS} --select tag:obt"
        ),
    )
    snapshots = BashOperator(
        task_id="dbt_snapshots",
        bash_command=(
            "set -euo pipefail\n"
            "snapshot_dir=/opt/airflow/walmart_project/snapshots\n"
            "if [ -n \"$(find \"$snapshot_dir\" -type f -name '*.sql' "
            "-print -quit 2>/dev/null)\" ]; then\n"
            f"  {DBT} snapshot {DBT_ARGS}\n"
            "else\n"
            "  echo 'No dbt snapshots configured; skipping.'\n"
            "fi"
        ),
    )
    gold_models = BashOperator(
        task_id="dbt_gold_fact_dimension_models",
        bash_command=(
            f"set -euo pipefail\n{DBT} run {DBT_ARGS} "
            "--select path:models/gold --exclude tag:obt"
        ),
    )
    gold_tests = BashOperator(
        task_id="dbt_gold_tests",
        bash_command=(
            f"set -euo pipefail\n{DBT} test {DBT_ARGS} "
            "--select path:models/gold"
        ),
    )
    obt >> snapshots >> gold_models >> gold_tests


walmart_dbt_silver()
walmart_dbt_gold()
