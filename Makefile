PY ?= python
export PYTHONPATH := src

.PHONY: setup data run test dag-check clean deploy up demo down reset gold rerun

setup:            ## create a venv and install local deps (needs Java 17)
	$(PY) -m venv .venv && .venv/bin/pip install -U pip setuptools wheel && .venv/bin/pip install -r requirements.txt

data:             ## regenerate sample data
	$(PY) scripts/generate_sample_data.py

run:              ## run bronze->silver->gold locally for all sample dates
	PYTHON=$(PY) ./scripts/run_local.sh && $(PY) scripts/show_gold.py

test:             ## unit tests
	$(PY) -m pytest -q tests

dag-check:        ## parse the Airflow DAG (needs apache-airflow + amazon provider installed)
	$(PY) -c "from airflow.models.dagbag import DagBag; b=DagBag('airflow/dags'); print(b.import_errors or 'DAG OK')"

deploy:           ## upload code + jars to S3 (ARTIFACTS_BUCKET=...)
	./scripts/deploy_to_s3.sh

clean:
	rm -rf _local_lake build spark-warehouse metastore_db .pytest_cache

# ---------------------------------------------------------------- free Docker stack (Codespaces)
COMPOSE := docker compose -f docker/docker-compose.yml

up:               ## start SeaweedFS (S3), Spark (EMR), Postgres (Snowflake) and Airflow
	./scripts/docker_demo.sh up

demo:             ## start the stack, run all 3 sample days through Airflow, print gold
	./scripts/docker_demo.sh

gold:             ## print the gold tables from the Docker stack
	$(COMPOSE) exec -T airflow python /opt/shopstream/scripts/show_gold.py --env docker

rerun:            ## re-run one day in Airflow, e.g. make rerun DAY=2026-12-05
	$(COMPOSE) exec -T airflow airflow tasks clear shopstream_medallion_docker -s $(DAY) -e $(DAY) -y

down:             ## stop the stack (data is kept)
	$(COMPOSE) down

reset:            ## stop the stack and delete all its data
	$(COMPOSE) down -v
