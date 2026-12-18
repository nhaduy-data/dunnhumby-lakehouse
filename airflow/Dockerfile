# Airflow image của nhóm: Airflow 3.3 slim + Spark Connect client + dbt-trino (TV4).
# Tự đứng được, không cần image de-labs/airflow:3.3.2-capstone build sẵn từ capstone.
FROM apache/airflow:slim-3.3.2-python3.12

# [postgres] = psycopg2 + asyncpg cho metadata DB; pyspark-client phải cùng bản với Spark server (4.1.3)
RUN pip install --no-cache-dir \
    "apache-airflow[postgres]==${AIRFLOW_VERSION}" \
    "pyspark-client==4.1.3" \
    "dbt-core>=1.10,<2" "dbt-trino>=1.10,<2"

# Tránh ModuleNotFoundError khi DagBag parse DAG hoặc import spark/jobs
ENV PYTHONPATH="/opt/airflow/dags:/opt/airflow/jobs:${PYTHONPATH}"
