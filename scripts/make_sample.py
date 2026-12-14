"""Build the small CI sample in sample/ from real TLC files in the landing directory.

Every row in the sample is a real TLC record. Per month it keeps:
  - a reproducible random sample of ordinary trips (reservoir, fixed seed), and
  - every "interesting" record, capped per rule: pickups outside the file month (late arrivals
    and bad clocks), each cleansing-rule failure, exact duplicates, and trips in the zones of
    the simulated SCD2 change around its effective date.

So the sample is deliberately biased towards edge cases; its counts are not representative of
the full data. The layout mirrors the TLC CDN so `nyc-taxi-ingest --base-url` can read it.
"""

from __future__ import annotations

import argparse
import shutil
from pathlib import Path

import duckdb

SCD2_ZONES = (41, 74, 75, 166)  # must match transform/seeds/zone_changes.csv
MONEY = (
    "fare_amount, extra, mta_tax, tip_amount, tolls_amount, improvement_surcharge, "
    "congestion_surcharge, Airport_fee, total_amount"
)
ALL_COLUMNS = (
    "VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, passenger_count, trip_distance, RatecodeID, "
    "store_and_fwd_flag, PULocationID, DOLocationID, payment_type, " + MONEY
)


def sample_month(con: duckdb.DuckDBPyConnection, src: Path, dest: Path, rows: int, cap: int, seed: int) -> int:
    month = src.stem.rsplit("_", 1)[-1]
    money_least = "least(" + ", ".join(f"coalesce({c.strip()}, 0)" for c in MONEY.split(",")) + ")"
    edge_rules = [
        f"strftime(tpep_pickup_datetime, '%Y-%m') <> '{month}'",
        "tpep_dropoff_datetime <= tpep_pickup_datetime",
        "tpep_dropoff_datetime - tpep_pickup_datetime > interval 24 hours",
        f"{money_least} < 0",
        "payment_type = 0",
        f"PULocationID in {SCD2_ZONES} and day(tpep_pickup_datetime) between 13 and 17",
    ]
    edge_selects = "\nunion all\n".join(
        f"(select file_row_number from src where {rule} order by file_row_number limit {cap})" for rule in edge_rules
    )
    sql = f"""
    copy (
        with src as (
            select * from read_parquet('{src}', file_row_number = true)
        ),
        duplicates as (  -- partition by treats NULLs as equal, unlike a join
            select file_row_number from src qualify count(*) over (partition by {ALL_COLUMNS}) > 1
        ),
        picked as (
            (select file_row_number from src using sample reservoir({rows} rows) repeatable ({seed}))
            union all
            {edge_selects}
            union all
            (select file_row_number from duplicates)
        )
        select * exclude (file_row_number)
        from src
        where file_row_number in (select file_row_number from picked)
        order by file_row_number
    ) to '{dest}' (format parquet, compression zstd)
    """
    dest.parent.mkdir(parents=True, exist_ok=True)
    con.execute(sql)
    return con.execute(f"select count(*) from read_parquet('{dest}')").fetchone()[0]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--out", type=Path, default=Path("sample"))
    parser.add_argument("--rows-per-month", type=int, default=1500)
    parser.add_argument("--edge-cap", type=int, default=25)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    con = duckdb.connect()
    con.execute("set threads = 1; set memory_limit = '1GB'")  # one thread keeps the output reproducible
    for src in sorted((args.raw_dir / "yellow_tripdata").glob("yellow_tripdata_*.parquet")):
        dest = args.out / "trip-data" / src.name
        count = sample_month(con, src, dest, args.rows_per_month, args.edge_cap, args.seed)
        print(f"{dest}: {count} rows, {dest.stat().st_size:,} bytes")
    zones_dest = args.out / "misc" / "taxi_zone_lookup.csv"
    zones_dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(args.raw_dir / "reference" / "taxi_zone_lookup.csv", zones_dest)
    print(f"{zones_dest}: copied")


if __name__ == "__main__":
    main()
