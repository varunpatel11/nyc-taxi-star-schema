# Modeling notes

This document explains the design decisions behind the star schema: the grain, the keys, the
slowly changing dimension, the incremental load and how late data is handled. It ends with the
trade-offs and what would change at 100x the data.

## Layers

| Layer | Schema | Materialization | Purpose |
|---|---|---|---|
| Landing | files in `data/raw/` | Parquet / CSV + `_manifest.json` | Raw files exactly as TLC publishes them, plus a manifest of what landed when |
| Staging | `staging` | views | Typing and renaming, one row per raw record, an `exclusion_reason` per record |
| Intermediate | `intermediate` | views | The zone lookup "as of" a date, fed to the snapshot |
| Snapshot | `snapshots` | dbt snapshot | SCD Type 2 history of zones |
| Core | `core` | tables + one incremental table | The star schema: `fact_trips` and five dimensions |
| Marts | `marts` | incremental + table | Answers to business questions |
| Audit | `audit` | view | Row-count reconciliation from raw to fact |

Staging never drops rows. It labels them. That one rule makes the reconciliation possible:
every raw row ends up either in the fact, excluded under a named rule, or collapsed as an exact
duplicate, and a test fails the build if the numbers stop adding up.

## Grain

`fact_trips` has **one row per distinct yellow taxi trip**.

TLC publishes no trip identifier, so the grain needs a constructed key. `trip_key` is an md5
over every attribute of the record (vendor, both timestamps, both locations, passenger count,
distance, rate code, store-and-forward flag, payment type and all nine money columns). Two
records with the same key are indistinguishable, so they are the same trip. In January to
March 2024 exactly one such pair exists (in the February file).

The obvious alternative, a key on `(vendor, pickup time, pickup location)`, is not unique in
this data. In January to March 2024, 143,972 such combinations are shared by two or more
distinct valid trips (290,682 trips in total): busy zones see several pickups in the same second
from the same vendor.

## Keys

| Table | Key | Type | Why |
|---|---|---|---|
| `fact_trips` | `trip_key` | md5 of the full record | No natural id exists; this makes the merge idempotent |
| `dim_date` | `date_key` | `yyyymmdd` integer | Conventional, readable, sortable; lets a fact be pruned by date without a join |
| `dim_zone` | `zone_sk` | md5 of `(location_id, dbt_valid_from)` | One key per version of a zone |
| `dim_vendor`, `dim_rate_code`, `dim_payment_type` | `*_sk` | md5 of the natural code | Same scheme everywhere |

**Why hash keys rather than `row_number()` integers.** The dimensions are rebuilt as tables on
every run while `fact_trips` is incremental. A sequence-style key can change on a rebuild (a new
code sorts in front of an old one), and then millions of existing fact rows silently point at
the wrong dimension row. A hash of the natural key, plus `valid_from` for the SCD2 dimension,
comes out the same on every rebuild. The cost is size: a 32-character string key is far wider
than a 4-byte integer (see [trade-offs](#trade-offs)).

**Unknown members.** Every dimension has a row with key `000...0` ("Unknown"). The fact never
holds a NULL foreign key: a Flex Fare record with no rate code points at the unknown rate code,
which keeps inner joins safe and makes "unknown" countable.

## The star

```
                 dim_date (x2: pickup, drop-off)
                        |
dim_vendor --- fact_trips --- dim_zone (x2, SCD2: pickup, drop-off)
                 /         \
      dim_rate_code     dim_payment_type
```

`dim_date` and `dim_zone` are role-playing dimensions: each is joined twice, once for the
pickup and once for the drop-off.

Measures are additive (fares, tips, tolls, surcharges, total, distance, duration) except
`passenger_count`, which is semi-additive at best and is reported as an average.

## SCD Type 2 on zones

**The change is simulated.** TLC publishes the zone lookup as one current file with no change
history, and zones almost never change. To exercise SCD2 honestly, `seeds/zone_changes.csv`
invents one change: four Upper Manhattan zones (Central Harlem, East Harlem North, East Harlem
South, Morningside Heights) move from service zone "Boro Zone" to "Yellow Zone" on 2024-02-15.
Every row in that file says SIMULATED. It is not a real TLC change.

How it flows:

1. `int_taxi_zones_as_of` shows the zone lookup as the upstream system would have shown it just
   before `var('zone_as_of')`: the TLC file with any change from the change log that took effect
   before that date. `updated_at` is the effective date of the latest applied change, or
   1900-01-01 for zones that never changed.
2. Each Airflow run passes its data interval end as `zone_as_of`. The January run sees the
   original zones. The February run sees the reassignment.
3. `snap_taxi_zones` is a dbt snapshot with the **timestamp strategy** on `updated_at`. So
   `dbt_valid_from` is the **business effective date** of a change (2024-02-15), not the moment
   the snapshot happened to run. The open version ends at 9999-12-31
   (`dbt_valid_to_current`), which keeps range joins simple.
4. `dim_zone` adds `zone_sk`, `valid_from`, `valid_to`, `is_current`, `version_number`, and an
   unknown member. The first observed version of each zone is extended back to 1900-01-01,
   because the snapshot cannot know states it never saw.
5. `fact_trips` joins each trip to the version **valid at pickup time**:
   `pickup_at >= valid_from and pickup_at < valid_to`. The drop-off zone is resolved at pickup
   time too, so one trip has one point in time.

Why timestamp, not check strategy: the check strategy stamps versions with the snapshot run
time. A monthly batch that runs on March 1 would date a February 15 change to March 1, and two
weeks of trips would be attributed to the wrong version.

Why a snapshot and not a model built from the change log: in a real system the upstream table
is overwritten in place and the change log does not exist. The snapshot is the only place the
history is kept, which is also why `--full-refresh` does not touch it.

Tests that guard it:

- `assert_dim_zone_versions_are_contiguous`: per zone, no overlaps, no gaps, exactly one current
  version.
- `assert_fact_zone_version_valid_at_pickup`: every fact row's zone version contains its pickup
  time, for both pickup and drop-off.
- `run_scenario.py` checks that the four changed zones have two versions each and that trips
  reference both.

`analyses/scd2_service_zone_by_week.sql` shows the effect: the week of 2024-02-12 splits across
"Boro Zone" and "Yellow Zone", and nothing before the change is restated.

## Incremental strategy

`fact_trips` is `materialized='incremental'`, `incremental_strategy='merge'`,
`unique_key='trip_key'`.

**Which rows a run processes.** Rows whose source file content landed after the newest
`_ingested_at` already in the fact:

```sql
where ingested_at > (select max(_ingested_at) from {{ this }})
   or source_file_month in (var('reprocess_months'))
```

`ingested_at` comes from the landing manifest. The ingest CLI sets it when a file's content first
lands and **keeps it when a download produces identical bytes**. So re-running ingest does not
make dbt reprocess anything, and a republished file (TLC does republish) is picked up because
its new content gets a new timestamp.

**Why a load-time watermark and not pickup time.** A watermark on `max(pickup_at)` would drop
every trip that arrives in a later file with an older pickup. Those are exactly the late-arriving
trips. The load-time watermark does not care when a trip happened, only when it arrived.

**Why merge.** Re-processing a file updates its rows in place. Running the same month twice,
or clearing an Airflow run, cannot double count. The run is also self-contained: Airflow always
passes `reprocess_months=[<run month>]`, so a DAG run for March re-merges March whether or not
its file is new.

**Duplicates.** Within a batch, `qualify row_number() over (partition by trip_key order by
ingested_at desc ...) = 1` keeps one copy, so the merge sees each key once.
Across batches the merge does the same thing: the most recently ingested copy wins. The audit
model applies the same rule to compute the expected fact count, so the two cannot drift apart
unnoticed.

**Proof, not assertion.** `scripts/run_scenario.py` runs the months one at a time and then:

- re-runs ingest and dbt: every file is skipped, 0 fact rows are written, fact and mart
  fingerprints are unchanged;
- reprocesses a month: its rows are rewritten, 0 are inserted, fingerprints are unchanged;
- full-refreshes `fact_trips` and everything downstream: the result is identical to the
  incremental result (same row count, same content fingerprint, same mart).

CI runs the same script on the committed sample; the README has the numbers from a real run.

## Late-arriving data

A trip is **late-arriving** when its pickup is before the month of the file it arrived in.
In January to March 2024 there are 39 of them (10, 10 and 19). They are not exotic: all of
them start in the last hour of the previous month's last day (for example 23:52 on January 31)
and 33 of the 39 end after midnight. TLC filed them with the next month. A pickup-dated fact puts them
on a day that an earlier run already loaded.

The handling, end to end:

1. **Staging** accepts pickups up to `late_arrival_max_months` (3) before the file month and up
   to one day after it. The one-day grace covers the mirror case: 7 trips that start a few
   minutes after midnight on the 1st but were filed with the earlier month. Anything else is a
   broken clock (2002, 2008 and 2009 pickups appear in 2024 files, 9 rows) and is excluded as
   `pickup_outside_file_window`.
2. **The fact** picks the trip up because the filter is on load time.
3. **The daily mart** is incremental by date. It finds the pickup dates touched by fact rows
   written in this run (`_loaded_at`), deletes those dates and rebuilds them from the fact
   (`delete+insert` on `pickup_date_key`). The 19 late trips in the March file touch
   2024-02-29, so that day is rebuilt and February's revenue is corrected.
4. **The test** `assert_daily_revenue_mart_matches_fact` recomputes the mart from the fact and
   fails on any difference. A mart that appended, or filtered on pickup date, would fail it.

The number is small in this dataset, but the failure mode it guards against is silent: the
totals would just be slightly wrong, forever.

## Cleansing rules

Applied in staging, first match wins. Excluded rows stay in staging with the reason.

| Rule | Reason code | Why |
|---|---|---|
| Missing pickup or drop-off time | `missing_timestamp` | Cannot be placed in time |
| Pickup more than 3 months before, or more than 1 day after, the file month | `pickup_outside_file_window` | Broken meter clocks |
| Drop-off at or before pickup | `non_positive_duration` | Impossible trip |
| Duration over 24 hours | `duration_over_24h` | Meter left running |
| Any money column negative | `negative_amount` | Refund and void adjustment records, not trips |

The negative-amount rule removes the most rows (1.3% to 1.6% of each month). Those records are
real: TLC records voids and disputes as negative copies of a trip. A production model would
load them into a separate adjustments fact so revenue nets correctly. Here they are excluded
and counted, and the README says so.

## Data quality tests

- **Schema tests**: `unique` and `not_null` on every key, `relationships` from every fact
  foreign key to its dimension, `accepted_values` on codes and the exclusion reasons.
- **Custom generic tests** (`tests/generic/`): `non_negative` (fares, tips, tolls, totals,
  distance) and `is_after` (drop-off after pickup, `valid_to` after `valid_from`).
- **Singular tests** (`tests/`): row-count reconciliation, SCD2 contiguity, point-in-time
  zone versions, and mart-versus-fact equality.

`audit_row_reconciliation` holds, per source file:

```
raw_rows = staged_rows
staged_rows = excluded_rows + valid_rows        (excluded split by rule)
valid_rows - duplicate_rows = expected_fact_rows
expected_fact_rows = fact_rows
```

## Orchestration

`dags/nyc_taxi_monthly.py`: `wait_for_tlc_file` (sensor) -> `ingest_month` -> `dbt_build`.

- `CronDataIntervalTimetable` makes each run cover `[month start, next month start)`, so the
  run month is `data_interval_start`. Airflow 3's default for cron schedules is a trigger
  timetable with no interval, so this is set explicitly.
- `catchup=True` and `max_active_runs=1`: backfilling 2024 replays the months oldest first.
  The order matters for the snapshot (it records changes as it sees them), not for the fact
  (merge is order-independent apart from which duplicate copy wins).
- TLC publishes a month about two months late. The sensor uses `mode="reschedule"`, checks twice
  a day and gives up after 90 days, without holding a worker slot while it waits.
- Retries with exponential backoff on every task. `dbt build` runs models, the snapshot and
  every test, so a failed data test fails the task and stops bad data reaching the marts.

The DAG is validated in CI only (Airflow is too heavy for the laptop this was built on): the
`airflow-dag` job installs Airflow 3.4.1 with the official constraints file and imports the DAG
folder through `DagBag`, checking for import errors, task order, timetable, catchup, retries and
the templated commands.

## Trade-offs

- **md5 string keys.** Stable and portable, but wide: six 32-character keys per fact row, and
  random hashes compress poorly. The DuckDB file is about 1 GB for 9.4 million trips, against
  160 MB of source Parquet. At scale use a 64-bit hash stored as `BIGINT`, or integer keys
  assigned by a key-lookup table.
- **Full-table tests.** Every `dbt build` tests the whole fact, which is why the March build
  takes longer than January's. At scale, scope tests to the new batch (`where` config on tests)
  and run full scans on a schedule.
- **Republished files & full-row hash key.** Because `trip_key` hashes every attribute (including
  `fare_amount`, `tip_amount`, and `total_amount`), a republished file where a trip is deleted or
  corrected (same ride, different fare) produces a **new** `trip_key` and leaves the old row in
  `fact_trips`—silently duplicating the trip. Mitigations: replace the affected source month
  (`delete+insert` by `source_file_month`), or move to a vendor-issued natural trip ID when the
  upstream publishes one.
- **No-op re-run cost (51.4 s in DuckDB).** Even when `rerun` ingests 0 new files and writes 0
  fact rows (`results/2024-01_2024-03.json`), dbt still executes staging views over the full
  landing directory and runs all 87 tests (most of them full-table scans). At scale, gate staging
  reads by the manifest and scope tests to the newly ingested batch (running full-table checks
  nightly).
- **Verification boundary (local vs. CI).** The committed 9.4M-row report
  (`results/2024-01_2024-03.json`) was measured locally on macOS arm64 (DuckDB 2.0.1, 1 GB memory
  cap). GitHub Actions CI verifies the same code path on the 4,905-row biased edge-case sample.
- **Retroactive dimension changes.** A zone change that is recorded after the trips it affects
  are loaded (a change effective in February that the snapshot first sees in April) leaves those
  trips on the old version. `assert_fact_zone_version_valid_at_pickup` would fail, and
  reprocessing the affected months (`reprocess_months`) fixes it.
- **Watermark assumption.** `max(_ingested_at)` assumes a single writer whose clock moves
  forward. Two concurrent ingests could land a file with an older timestamp than one already
  loaded. A per-file "loaded versions" table removes that assumption.
- **DuckDB.** One file, one writer, one machine. Perfect for a portfolio and for this data size;
  not a shared warehouse.

## At 100x scale

100x is roughly 900 million trips for three months, or several billion for the full history.

- **Engine.** Move the transformations to Spark on Databricks (or BigQuery / Snowflake). The dbt
  models port with adapter changes; `qualify`, `merge` and range joins all exist there.
- **Storage and partitioning.** Land raw files in object storage (S3) and keep the fact as a
  Delta or Iceberg table partitioned by pickup month. The merge then only rewrites the
  partitions a batch touches, and late trips cost one extra partition rewrite, not a scan of
  the table.
- **Clustering.** Cluster (Z-order or liquid clustering on Databricks, clustering keys on
  Snowflake) by `pickup_date_key` and `pickup_zone_sk`, the two most common filters, so file
  skipping does most of the work.
- **Merge scope.** Add `incremental_predicates` so the merge only scans target partitions within
  the late-arrival window (`pickup_date_key >= <batch month - 3 months>`) instead of the whole
  table.
- **Incremental staging.** Today staging is a view and each run scans all landed files before
  filtering. At scale, staging would be incremental too, or the read would be limited to new
  files using the manifest.
- **Keys.** Switch to `BIGINT` hash keys (above) to cut fact width roughly in half.
- **SCD2 join.** A range join against a tiny dimension is cheap; at scale broadcast `dim_zone`
  (a few hundred rows) so the join never shuffles the fact.
- **Orchestration.** One DAG run per month still works. Add dataset-aware scheduling so marts
  run when the fact changes, and use Cosmos (or dbt Cloud) to turn each dbt model into its own
  Airflow task with its own retries.
- **Tests.** Keep reconciliation per batch and per partition, and move expensive full-table
  checks to a nightly job.
