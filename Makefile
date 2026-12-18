.PHONY: install test run dbt up down

install:
	pip install -r requirements-dev.txt

test:
	pytest -q

run:
	python -m ingestion.ingest --dt $$(date -u +%F)
	python -m ingestion.to_parquet --dt $$(date -u +%F)

dbt:
	cd dbt && dbt build --profiles-dir .

up:
	docker compose up -d --build

down:
	docker compose down
