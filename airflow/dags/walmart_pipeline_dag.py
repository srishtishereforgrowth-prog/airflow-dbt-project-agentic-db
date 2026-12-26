from __future__ import annotations

import pendulum

from airflow.providers.standard.operators.trigger_dagrun import (
    TriggerDagRunOperator,
)
from airflow.sdk import dag


@dag(
    dag_id="walmart_pipeline_master",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"),
    schedule="0 11 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "walmart-data-engineering", "retries": 0},
    tags=["walmart", "master"],
)
def walmart_pipeline_master():
    databricks_ingestion = TriggerDagRunOperator(
        task_id="databricks_connectivity_and_bronze",
        trigger_dag_id="walmart_databricks_ingestion",
        wait_for_completion=True,
        poke_interval=30,
        allowed_states=["success"],
        failed_states=["failed"],
    )
    dbt_silver = TriggerDagRunOperator(
        task_id="dbt_silver_pipeline",
        trigger_dag_id="walmart_dbt_silver",
        wait_for_completion=True,
        poke_interval=30,
        allowed_states=["success"],
        failed_states=["failed"],
    )
    dbt_gold = TriggerDagRunOperator(
        task_id="dbt_gold_pipeline",
        trigger_dag_id="walmart_dbt_gold",
        wait_for_completion=True,
        poke_interval=30,
        allowed_states=["success"],
        failed_states=["failed"],
    )
    databricks_ingestion >> dbt_silver >> dbt_gold


walmart_pipeline_master()
