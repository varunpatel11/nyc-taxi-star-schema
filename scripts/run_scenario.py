"""Run the monthly pipeline end to end and check its guarantees. Used locally and in CI.

Steps:
  load YYYY-MM   one Airflow DAG run per month: ingest the month, then `dbt build` with
                 zone_as_of = first day of the next month and reprocess_months = [month]
  rerun          ingest every month again and `dbt build` with nothing to reprocess:
                 every file is skipped, 0 fact rows written, fact and mart unchanged
  reprocess      re-merge one already-loaded month: rows are rewritten in place, none added,
                 fact and mart unchanged (what clearing an Airflow run does)
  full-refresh   rebuild fact_trips and everything downstream from scratch: identical to
                 the result of the incremental runs

Exits non-zero if any check fails. Writes a JSON report with every measured number.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import shutil
import subprocess
import sys
import time
from datetime import date
from pathlib import Path

import duckdb

from nyc_taxi import ingest

REPO = Path(__file__).resolve().parents[1]

FACT_STATE_SQL = """
select
    count(*) as fact_rows,
    count(*) filter (where is_late_arriving) as late_arriving_rows,
    coalesce(sum(total_amount), 0) as total_amount,
    coalesce(max(_loaded_at), timestamp '1900-01-01') as max_loaded_at,
    -- order-independent fingerprint of the business content (load timestamps excluded)
    coalesce(bit_xor(hash(trip_key, pickup_date_key, dropoff_date_key, pickup_zone_sk, dropoff_zone_sk,
        vendor_sk, rate_code_sk, payment_type_sk, total_amount, is_late_arriving, source_file_month)), 0)
        as fingerprint
from core.fact_trips
"""

MART_STATE_SQL = """
select
    count(*) as mart_rows,
    coalesce(max(_fact_loaded_at), timestamp '1900-01-01') as max_fact_loaded_at,
    coalesce(bit_xor(hash(pickup_date_key, pickup_borough, trip_count, total_amount)), 0) as fingerprint
from marts.mart_daily_revenue_by_borough
"""


def next_month_start(month: str) -> str:
    year, mon = int(month[:4]), int(month[5:])
    return (date(year + 1, 1, 1) if mon == 12 else date(year, mon + 1, 1)).isoformat()


class Scenario:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.db = args.db.resolve()
        self.raw_dir = args.raw_dir.resolve()
        self.env = {
            **os.environ,
            "NYC_TAXI_RAW_DIR": str(self.raw_dir),
            "NYC_TAXI_DUCKDB_PATH": str(self.db),
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        }
        self.steps: list[dict] = []
        self.failures: list[str] = []

    # -- helpers -------------------------------------------------------------------------
    def query(self, sql: str) -> dict:
        with duckdb.connect(str(self.db), read_only=True) as con:
            cur = con.execute(sql)
            names = [d[0] for d in cur.description]
            return dict(zip(names, cur.fetchone(), strict=True))

    def rows(self, sql: str) -> list[dict]:
        with duckdb.connect(str(self.db), read_only=True) as con:
            cur = con.execute(sql)
            names = [d[0] for d in cur.description]
            return [dict(zip(names, row, strict=True)) for row in cur.fetchall()]

    def dbt(self, *args: str, dbt_vars: dict) -> float:
        cmd = [
            "dbt",
            *args,
            "--project-dir",
            "transform",
            "--profiles-dir",
            "transform",
            "--vars",
            json.dumps(dbt_vars),
        ]
        print("$", " ".join(cmd), flush=True)
        started = time.perf_counter()
        result = subprocess.run(cmd, cwd=REPO, env=self.env, capture_output=True, text=True)
        elapsed = time.perf_counter() - started
        if result.returncode != 0:
            print(result.stdout[-6000:], result.stderr[-3000:], sep="\n")
            raise SystemExit(f"dbt {' '.join(args)} failed")
        summary = [line for line in result.stdout.splitlines() if "Done. PASS=" in line]
        print("  ", summary[-1].split("  ", 1)[-1] if summary else "(no summary)", f"in {elapsed:.1f}s")
        return elapsed

    def ingest(self, months: list[str]) -> tuple[dict[str, str], float]:
        started = time.perf_counter()
        actions = ingest.ingest(months, self.raw_dir, base_url=self.args.base_url)
        return actions, time.perf_counter() - started

    def check(self, ok: bool, message: str) -> None:
        print(f"   [{'PASS' if ok else 'FAIL'}] {message}")
        if not ok:
            self.failures.append(message)

    def state(self) -> tuple[dict, dict]:
        return self.query(FACT_STATE_SQL), self.query(MART_STATE_SQL)

    def record(self, name: str, before: tuple[dict, dict] | None, **extra) -> tuple[dict, dict]:
        fact, mart = self.state()
        prev_loaded = before[0]["max_loaded_at"] if before else "1900-01-01"
        prev_mart = before[1]["max_fact_loaded_at"] if before else "1900-01-01"
        written = self.query(
            f"""select count(*) as rows_written,
                       count(*) filter (where is_late_arriving) as late_rows_written,
                       count(distinct pickup_date_key) filter (where is_late_arriving) as late_pickup_dates
                from core.fact_trips where _loaded_at > timestamp '{prev_loaded}'"""
        )
        rebuilt = self.query(
            f"""select count(distinct pickup_date_key) as mart_dates_rebuilt
                from marts.mart_daily_revenue_by_borough
                where _fact_loaded_at > timestamp '{prev_mart}'"""
        )
        inserted = fact["fact_rows"] - (before[0]["fact_rows"] if before else 0)
        step = {
            "step": name,
            **extra,
            "fact_rows": fact["fact_rows"],
            "rows_written": written["rows_written"],
            "rows_inserted": inserted,
            "rows_updated": written["rows_written"] - inserted,
            "late_arriving_rows_written": written["late_rows_written"],
            "late_arriving_pickup_dates": written["late_pickup_dates"],
            "mart_dates_rebuilt": rebuilt["mart_dates_rebuilt"],
            "fact_late_arriving_total": fact["late_arriving_rows"],
        }
        self.steps.append(step)
        print("  ", {k: v for k, v in step.items() if k != "ingest_actions"}, flush=True)
        return fact, mart

    # -- scenario ------------------------------------------------------------------------
    def run(self) -> int:
        months = ingest.parse_months(self.args.months)
        if self.args.fresh:
            for path in (self.db, Path(f"{self.db}.wal"), Path(f"{self.db}.tmp")):
                if path.is_dir():
                    shutil.rmtree(path)
                else:
                    path.unlink(missing_ok=True)
        self.db.parent.mkdir(parents=True, exist_ok=True)
        total_started = time.perf_counter()

        state = None
        for month in months:
            print(f"\n== load {month}", flush=True)
            actions, ingest_s = self.ingest([month])
            dbt_s = self.dbt(
                "build",
                dbt_vars={"zone_as_of": next_month_start(month), "reprocess_months": [month]},
            )
            state = self.record(
                f"load {month}",
                state,
                ingest_actions=actions,
                ingest_seconds=round(ingest_s, 1),
                dbt_seconds=round(dbt_s, 1),
            )
        assert state is not None
        last_as_of = next_month_start(months[-1])

        print("\n== rerun (nothing new)", flush=True)
        actions, ingest_s = self.ingest(months)
        dbt_s = self.dbt("build", dbt_vars={"zone_as_of": last_as_of, "reprocess_months": []})
        after = self.record(
            "rerun", state, ingest_actions=actions, ingest_seconds=round(ingest_s, 1), dbt_seconds=round(dbt_s, 1)
        )
        self.check(all(a == "skipped" for a in actions.values()), "re-ingest skips every unchanged file")
        self.check(self.steps[-1]["rows_written"] == 0, "re-run writes 0 fact rows")
        self.check(after[0]["fingerprint"] == state[0]["fingerprint"], "re-run leaves fact_trips unchanged")
        self.check(after[1]["fingerprint"] == state[1]["fingerprint"], "re-run leaves the mart unchanged")
        state = after

        reprocess = months[-2] if len(months) > 1 else months[-1]
        print(f"\n== reprocess {reprocess}", flush=True)
        dbt_s = self.dbt("build", dbt_vars={"zone_as_of": last_as_of, "reprocess_months": [reprocess]})
        after = self.record(f"reprocess {reprocess}", state, dbt_seconds=round(dbt_s, 1))
        self.check(self.steps[-1]["rows_written"] > 0, "reprocess rewrites the month's rows")
        self.check(self.steps[-1]["rows_inserted"] == 0, "reprocess inserts no new rows (merge, not append)")
        self.check(after[0]["fingerprint"] == state[0]["fingerprint"], "reprocess leaves fact_trips content unchanged")
        self.check(after[1]["fingerprint"] == state[1]["fingerprint"], "reprocess leaves the mart unchanged")
        incremental = after

        print("\n== full refresh of fact_trips and downstream", flush=True)
        dbt_s = self.dbt("build", "--full-refresh", "--select", "fact_trips+", dbt_vars={"zone_as_of": last_as_of})
        full = self.state()
        self.steps.append({"step": "full refresh", "dbt_seconds": round(dbt_s, 1), "fact_rows": full[0]["fact_rows"]})
        self.check(full[0]["fact_rows"] == incremental[0]["fact_rows"], "full refresh has the same row count")
        self.check(full[0]["fingerprint"] == incremental[0]["fingerprint"], "full refresh equals incremental fact")
        self.check(full[1]["fingerprint"] == incremental[1]["fingerprint"], "full refresh equals incremental mart")

        if months[0] < "2024-02" <= months[-1]:  # the window spans the simulated 2024-02-15 zone change
            versions = self.query(
                """select count(*) filter (where n_versions = 2) as changed_zones,
                          count(*) filter (where n_versions = 2 and min_pickups > 0) as zones_with_trips_on_both
                   from (select z.location_id, count(distinct z.zone_sk) as n_versions,
                                min(coalesce(t.trips, 0)) as min_pickups
                         from core.dim_zone z
                         left join (select pickup_zone_sk, count(*) as trips from core.fact_trips group by 1) t
                           on t.pickup_zone_sk = z.zone_sk
                         group by 1)"""
            )
            changes = self.query("select count(*) as n from reference.zone_changes")["n"]
            self.check(versions["changed_zones"] == changes, f"SCD2 snapshot recorded 2 versions for {changes} zones")
            self.check(
                versions["zones_with_trips_on_both"] == changes, "trips attach to both the old and new zone version"
            )

        self.write_report(time.perf_counter() - total_started)
        if self.failures:
            print(f"\n{len(self.failures)} check(s) failed", file=sys.stderr)
            return 1
        print("\nall checks passed")
        return 0

    def write_report(self, total_seconds: float) -> None:
        reconciliation = self.rows(
            "select * exclude (source_file_name) from audit.audit_row_reconciliation order by source_file_month"
        )
        scd = self.rows(
            """select z.location_id, z.zone_name, z.service_zone, z.valid_from, z.valid_to,
                      count(f.trip_key) as pickups
               from core.dim_zone z left join core.fact_trips f on f.pickup_zone_sk = z.zone_sk
               where z.location_id in (select location_id from core.dim_zone group by 1 having count(*) > 1)
               group by all order by 1, 4"""
        )
        layers = self.query(
            """select (select count(*) from staging.stg_tlc__yellow_trips) as staging_rows,
                      (select count(*) from core.fact_trips) as fact_rows,
                      (select count(*) from core.dim_zone) as dim_zone_rows,
                      (select count(*) from snapshots.snap_taxi_zones) as snapshot_rows,
                      (select count(*) from marts.mart_daily_revenue_by_borough) as mart_daily_rows,
                      (select count(*) from marts.mart_zone_hourly_demand) as mart_hourly_rows"""
        )
        raw_rows = sum(r["raw_rows"] for r in reconciliation)
        report = {
            "months": self.args.months,
            "base_url": self.args.base_url,
            "environment": {
                "python": platform.python_version(),
                "duckdb": duckdb.__version__,
                "platform": platform.platform(),
                "cpus": os.cpu_count(),
                "duckdb_memory_limit": os.environ.get("NYC_TAXI_DUCKDB_MEMORY", "1GB"),
            },
            "total_seconds": round(total_seconds, 1),
            "raw_rows": raw_rows,
            "layers": layers,
            "raw_bytes": sum(p.stat().st_size for p in self.raw_dir.rglob("*.parquet")),
            "warehouse_bytes": self.db.stat().st_size,
            "steps": self.steps,
            "reconciliation": reconciliation,
            "scd2_versions": scd,
            "failures": self.failures,
        }
        self.args.report.parent.mkdir(parents=True, exist_ok=True)
        self.args.report.write_text(json.dumps(report, indent=2, default=str) + "\n")
        print(f"\nreport written to {self.args.report}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--months", nargs="+", required=True)
    parser.add_argument("--base-url", default=ingest.DEFAULT_BASE_URL)
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--db", type=Path, default=Path("data/warehouse.duckdb"))
    parser.add_argument("--report", type=Path, default=Path("data/scenario_report.json"))
    parser.add_argument("--fresh", action="store_true", help="delete the warehouse first (raw files are kept)")
    args = parser.parse_args()
    return Scenario(args).run()


if __name__ == "__main__":
    sys.exit(main())
