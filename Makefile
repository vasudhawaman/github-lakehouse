.PHONY: setup test lint up down logs bootstrap backfill dbt dashboard

setup:            ## local venv for scripts/tests
	python -m venv .venv && . .venv/bin/activate && pip install -r requirements-dev.txt

test:
	pytest -q

lint:
	ruff check . && ruff format --check .

up:               ## Airflow + dashboard
	docker compose up -d --build

down:
	docker compose down

logs:
	docker compose logs -f airflow-scheduler

bootstrap:        ## Snowflake account objects + raw tables
	python scripts/bootstrap_snowflake.py --step account && python scripts/bootstrap_snowflake.py --step raw

backfill:         ## make backfill START=2024-06-01T00 END=2024-06-01T23
	python scripts/run_pipeline.py --start $(START) --end $(END)

dbt:
	cd dbt && dbt build --profiles-dir .

dashboard:
	streamlit run dashboard/app.py
