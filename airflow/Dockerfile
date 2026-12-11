FROM de-labs/airflow:3.3.2-capstone

USER airflow

# Bổ sung dbt-core và dbt-trino tương thích Python 3.12
RUN pip install --no-cache-dir "dbt-core~=1.9.0" "dbt-trino~=1.9.0"

# Tránh ModuleNotFoundError khi DagBag parse DAG hoặc import spark/jobs
ENV PYTHONPATH="/opt/airflow/dags:/opt/airflow/jobs:${PYTHONPATH}"
