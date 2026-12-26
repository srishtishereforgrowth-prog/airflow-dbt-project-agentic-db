FROM apache/airflow:3.4.1

USER airflow

RUN pip install --no-cache-dir "databricks-sdk==0.157.0"

RUN python -m venv /opt/airflow/dbt_venv \
    && /opt/airflow/dbt_venv/bin/pip install --no-cache-dir \
        "dbt-core==1.12.8" \
        "dbt-databricks==1.13.2"
