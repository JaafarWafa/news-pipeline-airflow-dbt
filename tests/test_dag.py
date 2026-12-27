"""Needs Airflow, which has its own environment: skipped where it is missing."""

from pathlib import Path

import pytest

pytest.importorskip("airflow")
from airflow.dag_processing.dagbag import DagBag

DAGS = Path(__file__).resolve().parent.parent / "dags"


def test_dag_loads_and_runs_the_steps_in_order():
    bag = DagBag(dag_folder=str(DAGS))
    assert bag.import_errors == {}
    dag = bag.dags["news_pipeline"]
    order = ["collect_feeds", "clean_with_spark", "build_models_with_dbt", "publish_tables"]
    assert [task.task_id for task in dag.topological_sort()] == order
    for before, after in zip(order, order[1:]):
        assert dag.get_task(before).downstream_task_ids == {after}
