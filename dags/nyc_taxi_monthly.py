"""Monthly NYC TLC yellow taxi load: wait for the month's file, ingest it, then `dbt build`.

One DAG run = one source month (its data interval). Design choices:

- **Explicit data intervals.** ``CronDataIntervalTimetable`` gives each run
  ``[month start, next month start)``, so ``data_interval_start`` names the month to load.
- **Backfill friendly.** ``catchup=True`` replays every month since ``start_date``;
  ``max_active_runs=1`` runs them oldest first, which is the order the zone snapshot expects.
- **Idempotent runs.** Ingest skips unchanged files and dbt merges on ``trip_key``. The dbt
  task always passes ``reprocess_months=[<run month>]``, so clearing or re-running a DAG run
  re-merges exactly that month and never duplicates a trip.
- **TLC publishes about two months late.** A sensor in ``reschedule`` mode checks for the file
  twice a day for up to 90 days without holding a worker slot.
"""

from __future__ import annotations

import os
import urllib.error
import urllib.request
from datetime import UTC, datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable

PROJECT_DIR = os.environ.get("NYC_TAXI_PROJECT_DIR", "/opt/airflow/nyc-taxi-star-schema")
TLC_BASE_URL = os.environ.get("NYC_TAXI_BASE_URL", "https://d37ci6vzurychx.cloudfront.net")

RUN_MONTH = "{{ data_interval_start.strftime('%Y-%m') }}"
RUN_INTERVAL_END = "{{ data_interval_end.strftime('%Y-%m-%d') }}"


def tlc_file_published(month: str, base_url: str = TLC_BASE_URL) -> bool:
    """True once the month's trip file exists. CloudFront answers 403 for missing objects."""
    url = f"{base_url}/trip-data/yellow_tripdata_{month}.parquet"
    request = urllib.request.Request(url, method="HEAD")
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return response.status == 200
    except urllib.error.HTTPError as exc:
        if exc.code in (403, 404):
            return False
        raise


DBT_VARS = '{"zone_as_of": "' + RUN_INTERVAL_END + '", "reprocess_months": ["' + RUN_MONTH + '"]}'

with DAG(
    dag_id="nyc_taxi_monthly",
    description="Ingest one month of TLC yellow taxi trips and rebuild the star schema",
    schedule=CronDataIntervalTimetable("0 6 1 * *", timezone="UTC"),
    start_date=datetime(2024, 1, 1, tzinfo=UTC),
    catchup=True,
    max_active_runs=1,
    default_args={
        "owner": "data-engineering",
        "retries": 2,
        "retry_delay": timedelta(minutes=10),
        "retry_exponential_backoff": True,
    },
    tags=["nyc-taxi", "dbt", "duckdb"],
    doc_md=__doc__,
) as dag:
    wait_for_file = PythonSensor(
        task_id="wait_for_tlc_file",
        python_callable=tlc_file_published,
        op_kwargs={"month": RUN_MONTH},
        mode="reschedule",
        poke_interval=timedelta(hours=12),
        timeout=timedelta(days=90),
    )

    ingest_month = BashOperator(
        task_id="ingest_month",
        bash_command=f"cd {PROJECT_DIR} && nyc-taxi-ingest --months {RUN_MONTH}",
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            f"cd {PROJECT_DIR} && dbt build --project-dir transform --profiles-dir transform --vars '{DBT_VARS}'"
        ),
        # dbt runs models, the snapshot and every test; a failed test fails the task.
        retries=1,
    )

    wait_for_file >> ingest_month >> dbt_build
