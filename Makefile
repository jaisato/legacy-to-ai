SHELL := /bin/bash
COMPOSE = bash scripts/local.sh
.PHONY: bootstrap local-up local-check local-down test
bootstrap:
	bash scripts/bootstrap.sh
.PHONY: deploy-check deploy rollback
deploy-check:
	python3 scripts/release-deploy.py check $(DEPLOY_ARGS)
deploy:
	python3 scripts/release-deploy.py deploy $(DEPLOY_ARGS)
rollback:
	python3 scripts/release-deploy.py rollback $(DEPLOY_ARGS)

local-core-up: bootstrap
	$(COMPOSE) up --build --wait --wait-timeout 300
	$(COMPOSE) up -d --no-deps connector-init
	$(COMPOSE) wait connector-init
local-up: local-core-up
	$(COMPOSE) --profile search --profile analytics --profile assistant up --build --wait --wait-timeout 1800
	$(MAKE) generation-init
	$(MAKE) generation-upgrade
local-check:
	bash scripts/local-check.sh
local-down:
	$(COMPOSE) --profile search --profile analytics --profile assistant --profile assistant-init --profile observability down
test: test-generation-cli eval-validate
	bash scripts/test.sh
.PHONY: seed format
seed:
	bash scripts/seed.sh
format:
	bash scripts/test.sh spotless:apply

.PHONY: backup restore-check
backup:
	python3 scripts/backup-state.py backup $(BACKUP_ARGS)
restore-check:
	python3 scripts/backup-state.py restore-check $(BACKUP_ARGS)

.PHONY: renew-demo
renew-demo:
	bash scripts/seed.sh --renew-tokens

.PHONY: test-cdc cdc-check
test-cdc:
	bash scripts/test.sh clean verify -Dcdc.tests=true
cdc-check:
	$(COMPOSE) run --rm --no-deps connector-init check

.PHONY: local-core-up test-search
test-search:
	bash scripts/test-search.sh

.PHONY: test-real-model
test-real-model:
	python3 scripts/test-real-model.py

.PHONY: audit-candidate
audit-candidate:
	python3 scripts/audit-candidate.py $(AUDIT_ARGS)

.PHONY: portfolio-demo
portfolio-demo:
	node scripts/record-portfolio-demo.cjs

.PHONY: reconcile
reconcile:
	$(COMPOSE) --profile search run --rm --no-deps maintenance

.PHONY: backfill
backfill:
	$(COMPOSE) run --rm --no-deps --entrypoint python maintenance /recover.py backfill

.PHONY: reindex generation-status test-real-generations
reindex:
	$(COMPOSE) run --rm --no-deps --entrypoint python maintenance /generations.py rebuild --template v3
generation-status:
	$(COMPOSE) run --rm --no-deps --entrypoint python maintenance /generations.py generation-status
test-real-generations:
	python3 scripts/test-real-generations.py

.PHONY: generation-upgrade test-real-bounds
generation-upgrade:
	$(COMPOSE) run --rm --no-deps --entrypoint python maintenance /generations.py upgrade-v3
test-real-bounds:
	python3 scripts/test-real-bounds.py

.PHONY: test-generation-cli
test-generation-cli:
	python3 scripts/test-generation-cli.py
	python3 scripts/test-bounds-harness.py
	python3 scripts/test-generation-init.py

.PHONY: eval eval-validate
eval:
	python3 evaluation/evaluate.py $(EVAL_ARGS)

eval-validate:
	python3 evaluation/evaluate.py --validate

.PHONY: eval-dataset
eval-dataset:
	bash evaluation/seed-dataset.sh

.PHONY: eval-load chaos
eval-load:
	python3 evaluation/load.py $(LOAD_ARGS)

chaos:
	python3 evaluation/load.py --outage 300 $(LOAD_ARGS)

.PHONY: analytics-baseline analytics-baseline-status
analytics-baseline:
	$(COMPOSE) run --rm --no-deps analytics-admin create
analytics-baseline-status:
	$(COMPOSE) run --rm --no-deps analytics-admin get

.PHONY: analytics-up test-analytics
analytics-up: bootstrap
	$(COMPOSE) --profile analytics up --build --wait --wait-timeout 600 analytics-ingest analytics-daemon analytics-web
test-analytics:
	bash scripts/test-analytics.sh

.PHONY: analytics-query analytics-reconcile test-lake
analytics-query:
	$(COMPOSE) run --rm --no-deps analytics-query
analytics-reconcile:
	python3 scripts/analytics-reconcile.py
test-lake:
	bash scripts/test-lake.sh

.PHONY: generation-init
generation-init:
	$(COMPOSE) --profile assistant --profile assistant-init up -d --no-deps generation-init
	$(COMPOSE) --profile assistant --profile assistant-init wait generation-init

.PHONY: assistant-up test-real-assistant
assistant-up: bootstrap
	$(COMPOSE) --profile assistant up --wait --wait-timeout 1800 generation
	$(MAKE) generation-init
	$(COMPOSE) up --build --wait app
test-real-assistant:
	python3 scripts/test-real-assistant.py

.PHONY: assistant-demo-order
assistant-demo-order:
	python3 scripts/seed-assistant-demo.py


.PHONY: ops-up ops-check
ops-up: bootstrap
	LOCAL_OBSERVABILITY=1 $(COMPOSE) --profile search --profile analytics up -d --build --wait --wait-timeout 600 app search prometheus tempo grafana analytics-metrics

ops-check:
	python3 scripts/check-observability.py
