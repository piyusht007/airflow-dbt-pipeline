# Airflow image with the pipeline's runtime deps.
# dbt lives in its own virtualenv so its pins never fight Airflow's constraint file.
FROM apache/airflow:2.10.5-python3.12

USER airflow

COPY requirements-airflow.txt /tmp/requirements-airflow.txt
RUN pip install --no-cache-dir \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt" \
      -r /tmp/requirements-airflow.txt

RUN python -m venv /home/airflow/dbt-venv \
 && /home/airflow/dbt-venv/bin/pip install --no-cache-dir "dbt-core>=1.10,<1.12" "dbt-duckdb>=1.10,<1.12"

ENV DBT_BIN=/home/airflow/dbt-venv/bin/dbt
