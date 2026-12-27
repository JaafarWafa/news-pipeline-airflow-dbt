"""Daily news pipeline: collect, clean with Spark, model with dbt, publish."""

import os
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

HOME = os.environ.get("NEWS_HOME", "/opt/news")
PYTHON_BIN = os.environ.get("NEWS_PYTHON_BIN", "/opt/news-venv/bin")

# The day this run is about. A run started by hand can have no logical date.
RUN_DATE = "{{ (dag_run.logical_date or dag_run.run_after) | ds }}"

with DAG(
    dag_id="news_pipeline",
    description="RSS feeds to news trends, with PySpark and dbt",
    schedule="0 18 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,  # RSS feeds have no history, so past days cannot be collected
    max_active_runs=1,  # DuckDB accepts one writer at a time
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(minutes=30),
        "cwd": HOME,
    },
    tags=["news", "spark", "dbt"],
    doc_md=__doc__,
) as dag:
    collect = BashOperator(
        task_id="collect_feeds",
        bash_command=f"{PYTHON_BIN}/python -m pipeline.collect {RUN_DATE}",
        skip_on_exit_code=99,  # a day that was missed is skipped, not failed
    )

    clean = BashOperator(
        task_id="clean_with_spark",
        bash_command=f"{PYTHON_BIN}/python -m pipeline.clean {RUN_DATE}",
    )

    # "dbt build" loads the seed, builds the models and runs the tests in order.
    # If a test fails, the models that depend on it are skipped and so is publish.
    model = BashOperator(
        task_id="build_models_with_dbt",
        bash_command=f"{PYTHON_BIN}/dbt build --project-dir dbt --profiles-dir dbt",
        retries=0,  # a failed data test gives the same answer the second time
    )

    publish = BashOperator(
        task_id="publish_tables",
        bash_command=f"{PYTHON_BIN}/python -m pipeline.publish",
    )

    collect >> clean >> model >> publish
