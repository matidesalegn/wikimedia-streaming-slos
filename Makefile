# Wikimedia recent changes on Kafka + Schema Registry + Flink, with SLOs. `make help` lists targets.
SHELL := /bin/bash
DC := docker compose
TOOLS := $(DC) run --rm --no-deps tools
# SOURCE: live (Wikimedia EventStreams), synthetic (offline generator) or replay (data/capture.jsonl)
SOURCE ?= live
export SOURCE

.PHONY: help build up up-synthetic down reset status urls logs compat demo-breaking scenario drill drill-kill report capture test lint

help:  ## Show targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-14s %s\n", $$1, $$2}'

build:  ## Build the app and Flink images
	$(DC) build init jobmanager

up:  ## Start everything on the live Wikimedia feed (SOURCE=synthetic|replay to change)
	@mkdir -p data docs/results && chmod 777 data docs/results
	$(DC) up -d
	@$(MAKE) --no-print-directory urls

up-synthetic:  ## Start everything on the offline synthetic source
	$(MAKE) up SOURCE=synthetic

down:  ## Stop (keeps Kafka, ClickHouse and Prometheus data)
	$(DC) down

reset:  ## Stop and delete all data volumes and the saved stream position
	$(DC) down -v
	rm -f data/ingest_cursor.json

status:  ## Job state, SLIs and firing alerts
	@curl -s localhost:8088/jobs/overview | python3 -c "import json,sys; [print('flink job:', j['name'], j['state']) for j in json.load(sys.stdin)['jobs']]"
	@echo "sli: $$(curl -s localhost:8000/sli)"
	@echo "alerts: $$(curl -s localhost:9093/api/v2/alerts?active=true | python3 -c "import json,sys; print([a['labels']['alertname'] for a in json.load(sys.stdin)] or 'none')")"

urls:  ## Print the UIs
	@echo "Flink        http://localhost:8088"
	@echo "Prometheus   http://localhost:9090/alerts"
	@echo "Alertmanager http://localhost:9093"
	@echo "Jaeger       http://localhost:16686"
	@echo "ClickHouse   http://localhost:8123/play  (user wiki / wiki)"
	@echo "Schema Reg.  http://localhost:8081/subjects"

logs:  ## Follow ingest, Flink job submission and SLO exporter logs
	$(DC) logs -f ingest flink-job slo

compat:  ## Check schemas/*.avsc against the registered versions (fails on a breaking change)
	$(TOOLS) wikistream compat

demo-breaking:  ## Show the gate: v2 (optional field) passes, v3 (rename) is rejected
	$(TOOLS) wikistream compat schemas/evolution/v2-add-optional-field.avsc --subject wiki.recentchange-value
	-$(TOOLS) wikistream compat schemas/evolution/v3-breaking-rename.avsc --subject wiki.recentchange-value

scenario:  ## Acceptance: duplicates, out-of-order, late and invalid events through the running stack
	$(TOOLS) wikistream scenario

drill:  ## Outage drill: stop the Flink task manager, alert, runbook recovery, completeness check
	$(DC) run --rm --no-deps --user root -v /var/run/docker.sock:/var/run/docker.sock tools wikistream drill

drill-kill:  ## Hard kill: SIGKILL the task manager just after a window fires; replays must not add up
	$(DC) run --rm --no-deps --user root -v /var/run/docker.sock:/var/run/docker.sock tools wikistream drill --mode kill --outage-seconds 60

report:  ## Measured numbers for the last 30 settled minutes, into docs/results
	$(TOOLS) wikistream report --minutes 30

capture:  ## Record 10 minutes of the live feed to data/capture.jsonl (for SOURCE=replay)
	$(TOOLS) wikistream capture --out /data/capture.jsonl --seconds 600

test:  ## Unit tests inside the app image
	docker run --rm -v $$PWD:/app -w /app --entrypoint python wikistream/app:local -m pytest -q -p no:cacheprovider tests

lint:  ## Ruff and shellcheck
	ruff check src tests
	shellcheck docker/flink/submit-job.sh
