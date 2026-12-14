"""DAG import and structure tests. They need apache-airflow, which only the CI `airflow-dag`
job installs (it is too heavy for a laptop venv), so they are skipped everywhere else."""

from __future__ import annotations

import inspect
from pathlib import Path

import pytest

pytest.importorskip("airflow")

DAGS_DIR = Path(__file__).resolve().parents[1] / "dags"
DAG_ID = "nyc_taxi_monthly"


@pytest.fixture(scope="module")
def dagbag():
    try:  # Airflow 3.1+
        from airflow.dag_processing.dagbag import DagBag
    except ImportError:  # older Airflow
        from airflow.models.dagbag import DagBag
    kwargs = {"dag_folder": str(DAGS_DIR)}
    # Newer Airflow dropped this argument; examples are also off via AIRFLOW__CORE__LOAD_EXAMPLES.
    if "include_examples" in inspect.signature(DagBag).parameters:
        kwargs["include_examples"] = False
    return DagBag(**kwargs)


@pytest.fixture(scope="module")
def dag(dagbag):
    return dagbag.dags[DAG_ID]


def test_dag_folder_imports_without_errors(dagbag):
    assert dagbag.import_errors == {}
    assert DAG_ID in dagbag.dags


def test_tasks_run_in_order(dag):
    assert dag.task_dict.keys() == {"wait_for_tlc_file", "ingest_month", "dbt_build"}
    assert dag.get_task("wait_for_tlc_file").downstream_task_ids == {"ingest_month"}
    assert dag.get_task("ingest_month").downstream_task_ids == {"dbt_build"}


def test_schedule_is_monthly_and_backfill_friendly(dag):
    from airflow.timetables.interval import CronDataIntervalTimetable

    assert isinstance(dag.timetable, CronDataIntervalTimetable)
    assert dag.catchup is True
    assert dag.max_active_runs == 1


def test_every_task_retries(dag):
    for task in dag.tasks:
        assert task.retries >= 1, task.task_id


def test_sensor_does_not_hold_a_worker_slot(dag):
    assert dag.get_task("wait_for_tlc_file").mode == "reschedule"


def test_dbt_build_reprocesses_the_run_month(dag):
    command = dag.get_task("dbt_build").bash_command
    assert "dbt build" in command
    assert '"reprocess_months": ["{{ data_interval_start.strftime(\'%Y-%m\') }}"]' in command
    assert '"zone_as_of": "{{ data_interval_end.strftime(\'%Y-%m-%d\') }}"' in command
    ingest_command = dag.get_task("ingest_month").bash_command
    assert "nyc-taxi-ingest --months {{ data_interval_start.strftime('%Y-%m') }}" in ingest_command
