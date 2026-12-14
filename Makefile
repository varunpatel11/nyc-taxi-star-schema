.PHONY: install lint test ingest build scenario sample-scenario docs clean

PY ?= python
MONTHS ?= 2024-01..2024-03
DBT = dbt --no-send-anonymous-usage-stats
DBT_ARGS = --project-dir transform --profiles-dir transform
SAMPLE_PORT ?= 8765

install:            ## editable install with dbt and dev tools
	$(PY) -m pip install -e ".[dbt,dev]"

lint:
	ruff check . && ruff format --check .

test:               ## unit tests (the DAG tests skip unless Airflow is installed)
	pytest

ingest:             ## download MONTHS of real TLC data into data/raw
	nyc-taxi-ingest --months $(MONTHS)

build:              ## dbt build over whatever is in data/raw
	$(DBT) build $(DBT_ARGS)

scenario:           ## month-by-month load of real data + idempotency and full-refresh checks
	$(PY) scripts/run_scenario.py --months $(MONTHS) --fresh

sample-scenario:    ## the same scenario on the committed sample, served over HTTP (what CI runs)
	rm -rf build
	$(PY) -m http.server $(SAMPLE_PORT) --bind 127.0.0.1 --directory sample >/dev/null 2>&1 & \
	  pid=$$!; sleep 1; \
	  $(PY) scripts/run_scenario.py --base-url http://127.0.0.1:$(SAMPLE_PORT) --months 2024-01..2024-03 \
	    --raw-dir build/raw --db build/warehouse.duckdb --report build/scenario_report.json --fresh; \
	  status=$$?; kill $$pid; exit $$status

docs:               ## dbt docs site (lineage graph) at http://localhost:8080
	$(DBT) docs generate $(DBT_ARGS) && $(DBT) docs serve $(DBT_ARGS)

clean:
	rm -rf build transform/target transform/logs
