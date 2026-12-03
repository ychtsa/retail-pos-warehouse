.PHONY: up demo test mutations full stop

# Match bind-mount ownership on Linux. Docker Desktop maps the host user's files.
ifeq ($(shell uname -s),Linux)
export AIRFLOW_UID ?= $(shell id -u)
endif

up:
	mkdir -p data
	docker compose up -d --build

demo: up
	docker compose exec -T airflow python /opt/retail/scripts/demo.py

test: up
	docker compose exec -T airflow python -m pytest -q -p no:cacheprovider /opt/retail/tests

mutations: up
	docker compose exec -T airflow python /opt/retail/scripts/mutation_tests.py

full: up
	curl --fail --location --retry 2 --output data/online-retail.zip https://archive.ics.uci.edu/static/public/352/online+retail.zip
	unzip -o data/online-retail.zip 'Online Retail.xlsx' -d data
	docker compose exec -T airflow python /opt/retail/scripts/full_load.py '/opt/retail/data/Online Retail.xlsx' --root /opt/retail/data/uci

stop:
	docker compose stop
