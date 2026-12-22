# NYC Taxi Star Schema

[![CI](https://github.com/varunpatel11/nyc-taxi-star-schema/actions/workflows/ci.yml/badge.svg)](https://github.com/varunpatel11/nyc-taxi-star-schema/actions/workflows/ci.yml)

A dimensional model of NYC TLC yellow taxi trips, built with **dbt + DuckDB** and orchestrated
by **Airflow**. It loads real TLC data month by month into a star schema with an **SCD Type 2**
dimension, an **idempotent incremental fact** that keeps **late-arriving trips**, and tests that
reconcile every raw row to the fact.

The aim is correctness you can check, not size: every number below was measured on a laptop
run of January to March 2024, and the same checks run in CI on every push.

## What it does

- **Ingest** (`src/nyc_taxi/ingest.py`): a CLI that downloads monthly TLC Parquet files and the
  zone lookup into a landing directory with a manifest (size, sha256, ETag, ingest time).
  Re-runs skip unchanged files; a re-download with identical bytes keeps its original ingest
  time, so it does not trigger reprocessing.
- **Star schema** (`transform/`): `fact_trips` at one row per trip, plus `dim_date`, `dim_zone`
  (SCD2), `dim_vendor`, `dim_rate_code` and `dim_payment_type`, all with surrogate keys and an
  "Unknown" member.
- **Incremental fact**: MERGE on a deterministic trip key, filtered on **load time**, not pickup
  time, so a trip that shows up in a later month's file is kept and a re-run never duplicates.
- **SCD Type 2**: a dbt snapshot of the zone lookup (timestamp strategy). Each trip joins to the
  zone version valid **at pickup time**. The zone change is **simulated** (see below).
- **Data quality**: 87 dbt tests: unique, not_null, relationships, accepted_values, custom
  `non_negative` and `is_after` tests, and singular tests for row-count reconciliation, SCD2
  integrity and mart-versus-fact equality.
- **Marts**: daily revenue by borough (incremental by date, so late trips correct their own
  day) and zone demand by hour. Five example queries in `transform/analyses/`.
- **Airflow** (`dags/nyc_taxi_monthly.py`): monthly, backfill-friendly, sensor for the file,
  retries, idempotent runs. Tested in CI by importing the DAG under Airflow 3.4.

Design notes, trade-offs and what changes at 100x scale: [docs/MODELING.md](docs/MODELING.md).

## Pipeline

```mermaid
flowchart LR
    TLC[(TLC CDN<br/>monthly Parquet<br/>+ zone CSV)] -->|nyc-taxi-ingest<br/>skip if unchanged| RAW[landing dir<br/>files + _manifest.json]
    RAW --> STG[staging views<br/>typed, renamed,<br/>exclusion_reason]
    SEED[seeds<br/>codes + simulated<br/>zone change log] --> INT[int_taxi_zones_as_of]
    STG --> INT
    INT --> SNAP[(snap_taxi_zones<br/>SCD2 snapshot)]
    SNAP --> DZ[dim_zone]
    SEED --> DIMS[dim_vendor<br/>dim_rate_code<br/>dim_payment_type]
    STG -->|merge on trip_key<br/>load-time watermark| FACT[(fact_trips)]
    DZ --> FACT
    DIMS --> FACT
    DD[dim_date] --> FACT
    FACT -->|rebuild touched dates| M1[mart_daily_revenue_by_borough]
    FACT --> M2[mart_zone_hourly_demand]
    STG --> AUD[audit_row_reconciliation]
    FACT --> AUD
    subgraph AF [Airflow DAG, one run per month]
      direction LR
      S[wait_for_tlc_file] --> I[ingest_month] --> B[dbt_build]
    end
```

## Star schema

```mermaid
erDiagram
    fact_trips }o--|| dim_date : "pickup_date_key / dropoff_date_key"
    fact_trips }o--|| dim_zone : "pickup_zone_sk / dropoff_zone_sk (version valid at pickup)"
    fact_trips }o--|| dim_vendor : vendor_sk
    fact_trips }o--|| dim_rate_code : rate_code_sk
    fact_trips }o--|| dim_payment_type : payment_type_sk

    fact_trips {
        varchar trip_key PK "md5 of the full record"
        int pickup_date_key FK
        int dropoff_date_key FK
        varchar pickup_zone_sk FK
        varchar dropoff_zone_sk FK
        varchar vendor_sk FK
        varchar rate_code_sk FK
        varchar payment_type_sk FK
        timestamp pickup_at
        timestamp dropoff_at
        int pickup_hour
        int passenger_count
        decimal trip_distance_miles
        bigint trip_duration_seconds
        decimal fare_amount
        decimal tip_amount
        decimal total_amount "plus 6 more money columns"
        boolean is_late_arriving
        date source_file_month
        timestamp _ingested_at "incremental watermark"
        timestamp _loaded_at
    }
    dim_zone {
        varchar zone_sk PK "md5(location_id, valid_from)"
        int location_id
        varchar borough
        varchar zone_name
        varchar service_zone "SCD2 tracked"
        timestamp valid_from
        timestamp valid_to
        boolean is_current
        int version_number
    }
    dim_date {
        int date_key PK "yyyymmdd"
        date date_day
        int year
        int month
        varchar day_name
        boolean is_weekend
    }
    dim_vendor {
        varchar vendor_sk PK
        int vendor_id
        varchar vendor_name
    }
    dim_rate_code {
        varchar rate_code_sk PK
        int rate_code_id
        varchar rate_code_description
    }
    dim_payment_type {
        varchar payment_type_sk PK
        int payment_type_id
        varchar payment_type_description
    }
```

## Results from a real run

`python scripts/run_scenario.py --months 2024-01..2024-03 --fresh` on real TLC data
(yellow taxi, January to March 2024): WSL2 on a Windows laptop, Python 3.12, dbt-core 1.12.8,
dbt-duckdb 1.11.1, DuckDB 2.0.1, DuckDB capped at **1 GB memory and 2 threads**. The full report
is the JSON the script writes; these numbers are copied from it (re-run report committed at [`results/2024-01_2024-03.json`](results/2024-01_2024-03.json) — exact same row counts, reconciliation, and SCD2 splits; wall times differ by machine).

**Row counts per layer**

| Layer | Rows |
|---|---:|
| Raw (3 Parquet files, 160 MB) | 9,554,778 |
| Staging (`stg_tlc__yellow_trips`) | 9,554,778 |
| Excluded by cleansing rules | 139,788 |
| Exact duplicates collapsed | 1 |
| **`fact_trips`** | **9,414,989** |
| `dim_zone` (265 zones + 4 extra SCD2 versions + Unknown) | 270 |
| `mart_daily_revenue_by_borough` | 721 |
| `mart_zone_hourly_demand` | 10,924 |

**Reconciliation per file** (`audit_row_reconciliation`, enforced by a test)

| File | Raw | Outside window | Duration <= 0 | Duration > 24h | Negative amount | Duplicates | Fact | Late-arriving |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2024-01 | 2,964,624 | 5 | 870 | 16 | 37,572 | 0 | 2,926,161 | 10 |
| 2024-02 | 3,007,526 | 2 | 803 | 12 | 40,740 | 1 | 2,965,968 | 10 |
| 2024-03 | 3,582,628 | 2 | 1,128 | 20 | 58,618 | 0 | 3,522,860 | 19 |

**Late-arriving trips: 39.** Each one starts in the last hour of the previous month (for
example 23:59 on February 29) but was filed with the next month. A pickup-date watermark would
have dropped all of them. Here the March load wrote 19 trips dated 2024-02-29 and rebuilt that
day in the daily mart. Also 7 trips that start just after midnight on the 1st were filed with
the earlier month; they are kept too.

**The incremental path, step by step**

| Step | What ran | dbt build | Fact rows written | Inserted | Updated | Mart dates rebuilt | Fact rows after |
|---|---|---:|---:|---:|---:|---:|---:|
| Load 2024-01 | ingest + build | 10.8 s | 2,926,161 | 2,926,161 | 0 | 33 | 2,926,161 |
| Load 2024-02 | ingest + build | 18.3 s | 2,965,968 | 2,965,968 | 0 | 31 | 5,892,129 |
| Load 2024-03 | ingest + build | 26.3 s | 3,522,860 | 3,522,860 | 0 | 33 | 9,414,989 |
| Re-run, nothing new | ingest (4 files skipped, 1.5 s) + build | 21.0 s | **0** | 0 | 0 | 0 | 9,414,989 |
| Reprocess 2024-02 | build with `reprocess_months` | 27.0 s | 2,965,968 | **0** | 2,965,968 | 31 | 9,414,989 |
| Full refresh | `--full-refresh -s fact_trips+` | 36.6 s | | | | | 9,414,989 |

Checks that passed (the script exits non-zero otherwise): the re-run left the fact and mart
content fingerprints unchanged; the reprocess rewrote February in place with the same content;
the full refresh produced exactly the same fact and mart as the incremental runs; the four
changed zones have two versions each and trips attach to both. Every incremental build ran all
104 dbt nodes (12 models, 4 seeds, 1 snapshot, 87 tests) green; the full refresh ran its 49
downstream nodes green. Whole scenario: **168 s**, including about 26 s of downloads. Peak
memory of the largest process: about 2 GB. The DuckDB file ends at 1.1 GB.

**SCD2 effect** (`analyses/scd2_service_zone_by_week.sql`): trips in the four reassigned zones
are reported as "Boro Zone" up to 2024-02-14 and "Yellow Zone" from 2024-02-15. The week of
2024-02-12 splits 4,515 / 7,079. History is not restated.

## What is simulated, and other honest caveats

- **The zone change is simulated.** TLC zones have no change history. `transform/seeds/zone_changes.csv`
  invents one: zones 41, 74, 75 and 166 move from "Boro Zone" to "Yellow Zone" on 2024-02-15.
  Everything else is real TLC data.
- **The CI sample is biased on purpose.** `sample/` holds 4,905 real TLC records (about 1,600 per
  month), chosen to include every edge case: late and early arrivals, each cleansing failure,
  the duplicate pair and trips around the simulated change. Its counts say nothing about the
  real distribution. `scripts/make_sample.py` rebuilds it.
- **Negative-amount records are excluded, not modelled.** They are TLC's void and refund
  adjustments (1.3% to 1.6% of each month). A production model would put them in an
  adjustments fact.
- **Airflow was never run locally.** The DAG is validated in CI by importing it under Airflow
  3.4.1 and checking its structure. It has not been run against a live scheduler.
- **Single machine.** DuckDB is one file and one writer. See [docs/MODELING.md](docs/MODELING.md#at-100x-scale)
  for what changes at scale.

## Quickstart

Needs Python 3.11+ and about 1.5 GB of disk for three months.

```bash
git clone https://github.com/varunpatel11/nyc-taxi-star-schema.git
cd nyc-taxi-star-schema
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dbt,dev]"

# The quick check: the CI scenario on the committed sample (under a minute, no downloads)
make sample-scenario

# The real thing: download 2024-01..03 and run the month-by-month scenario
make scenario MONTHS=2024-01..2024-03

# Or step by step
nyc-taxi-ingest --months 2024-01..2024-03          # lands files in data/raw
dbt build --project-dir transform --profiles-dir transform
dbt show  --project-dir transform --profiles-dir transform --select late_arriving_trips
```

Run dbt from the repository root: the profile and sources use paths relative to it
(`NYC_TAXI_RAW_DIR`, `NYC_TAXI_DUCKDB_PATH` and `NYC_TAXI_DUCKDB_MEMORY` override them).

Tests and lint: `make lint test`. The Airflow DAG tests skip unless Airflow is installed; CI
installs it.

## Layout

```
src/nyc_taxi/ingest.py        ingest CLI (idempotent, manifest, retries)
transform/                    dbt project
  models/staging/             typed views + cleansing labels
  models/intermediate/        zone lookup "as of" a date (snapshot input)
  snapshots/                  SCD2 snapshot of zones
  models/core/                fact_trips + 5 dimensions
  models/marts/               daily revenue by borough, zone demand by hour
  models/audit/               row-count reconciliation
  seeds/                      TLC code lists + the simulated zone change log
  tests/                      custom generic and singular tests
  analyses/                   example queries (run with dbt show)
dags/nyc_taxi_monthly.py      Airflow DAG
scripts/run_scenario.py       month-by-month load + idempotency/full-refresh checks
scripts/make_sample.py        builds sample/ from real files
sample/                       ~5k real records laid out like the TLC CDN (CI input)
tests/                        pytest: ingest (mocked HTTP) and DAG import
docs/MODELING.md              design decisions, trade-offs, scale-out plan
```

## Data

Trip records and the zone lookup are published by the
[NYC Taxi and Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
Vendor, rate code and payment type values follow the TLC yellow trip data dictionary. The code in this repository is MIT
licensed.

## Built with AI assistance

Designed and directed by Varun Patel; AI tools (Claude) assisted with drafting code, tests and documentation under review.
