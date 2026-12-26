from __future__ import annotations

import hashlib
import logging
import os

import pendulum

from airflow.exceptions import AirflowException
from airflow.sdk import dag, get_current_context, task

LOGGER = logging.getLogger(__name__)
BRONZE_TASK_KEYS = ["postgres_connectivity", "bronze_ingestion"]


@dag(
    dag_id="walmart_databricks_ingestion",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "walmart-data-engineering", "retries": 0},
    tags=["walmart", "databricks", "bronze"],
)
def walmart_databricks_ingestion():
    @task
    def validate_databricks_environment() -> None:
        required = (
            "DATABRICKS_HOST",
            "DATABRICKS_HTTP_PATH",
            "DATABRICKS_TOKEN",
            "DATABRICKS_JOB_ID",
        )
        missing = [name for name in required if not os.environ.get(name)]
        if missing:
            raise AirflowException(
                "Missing required Databricks environment variables: "
                + ", ".join(missing)
            )
        if not os.environ["DATABRICKS_HOST"].startswith("https://"):
            raise AirflowException("DATABRICKS_HOST must use HTTPS")
        if not os.environ["DATABRICKS_HTTP_PATH"].startswith("/sql/"):
            raise AirflowException(
                "DATABRICKS_HTTP_PATH must be a SQL warehouse HTTP path"
            )
        try:
            job_id = int(os.environ["DATABRICKS_JOB_ID"])
        except ValueError as error:
            raise AirflowException("DATABRICKS_JOB_ID must be an integer") from error
        if job_id <= 0:
            raise AirflowException("DATABRICKS_JOB_ID must be greater than zero")

    @task
    def trigger_and_wait_for_bronze() -> None:
        from databricks.sdk import WorkspaceClient
        from databricks.sdk.service.jobs import RunResultState

        host = os.environ["DATABRICKS_HOST"]
        token = os.environ["DATABRICKS_TOKEN"]
        job_id = int(os.environ["DATABRICKS_JOB_ID"])
        client = WorkspaceClient(host=host, token=token)

        job = client.jobs.get(job_id=job_id)
        task_keys = {
            task.task_key for task in (job.settings.tasks or [])
        }
        missing = set(BRONZE_TASK_KEYS) - task_keys
        if missing:
            raise AirflowException(
                f"Databricks job {job_id} is missing required task keys: "
                + ", ".join(sorted(missing))
            )

        context = get_current_context()
        token_seed = f"{context['dag'].dag_id}:{context['run_id']}:bronze"
        idempotency_token = hashlib.sha256(token_seed.encode("utf-8")).hexdigest()
        run = client.jobs.run_now(
            job_id=job_id,
            only=BRONZE_TASK_KEYS,
            idempotency_token=idempotency_token,
        ).result()
        result_state = run.state.result_state if run.state is not None else None
        if result_state != RunResultState.SUCCESS:
            raise AirflowException(
                f"Databricks job {job_id} run {run.run_id} ended with "
                f"result state {result_state}"
            )
        LOGGER.info(
            "Databricks Bronze tasks succeeded: job_id=%s run_id=%s",
            job_id,
            run.run_id,
        )

    validate_databricks_environment() >> trigger_and_wait_for_bronze()


walmart_databricks_ingestion()
