.PHONY: help setup up down test run backfill report lint

help:            ## show targets
	@grep -E '^[a-z]+:.*##' Makefile | awk -F':.*## ' '{printf "  %-10s %s\n", $$1, $$2}'
setup:           ## create .env and build images
	cp -n .env.example .env || true
	docker compose build
up:              ## start Airflow (http://localhost:8080)
	docker compose up airflow-init && docker compose up -d
down:            ## stop everything
	docker compose down
test:            ## run unit tests
	python -m pytest -q tests
run:             ## run one day locally without Airflow: make run DS=2026-11-01
	INIT=1 bash scripts/run_pipeline.sh $(DS)
backfill:        ## make backfill START=2026-10-01 END=2026-10-31
	INIT=1 bash scripts/run_pipeline.sh $(START) $(END)
report:          ## print KPI / DQ report from the warehouse
	bash scripts/report.sh 7
lint:            ## shellcheck the bash scripts (if installed)
	shellcheck scripts/*.sh
