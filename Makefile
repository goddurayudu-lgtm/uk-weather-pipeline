PY ?= python

.PHONY: test run backfill summary airflow

test:               ## unit + end-to-end tests (no network needed)
	$(PY) -m pytest -q

run:                ## fetch the latest rolling window from the live API
	PYTHONPATH=src $(PY) -m weather_pipeline.pipeline

backfill:           ## e.g. make backfill START=2024-01-01 END=2024-12-31
	PYTHONPATH=src $(PY) -m weather_pipeline.pipeline --start $(START) --end $(END)

summary:            ## print real results after a live run
	PYTHONPATH=src $(PY) scripts/summary.py

airflow:
	docker compose up
