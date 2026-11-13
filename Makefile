SHELL := /bin/bash
COMPOSE = bash scripts/local.sh
.PHONY: bootstrap local-up local-check local-down test
bootstrap:
	bash scripts/bootstrap.sh
local-up: bootstrap
	$(COMPOSE) up --build --wait --wait-timeout 300
	$(COMPOSE) run --rm --no-deps connector-init
local-check:
	bash scripts/local-check.sh
local-down:
	$(COMPOSE) down
test:
	bash scripts/test.sh
.PHONY: seed format
seed:
	bash scripts/seed.sh
format:
	bash scripts/test.sh spotless:apply

.PHONY: renew-demo
renew-demo:
	bash scripts/seed.sh --renew-tokens

.PHONY: test-cdc cdc-check
test-cdc:
	bash scripts/test.sh clean verify -Dcdc.tests=true
cdc-check:
	$(COMPOSE) run --rm --no-deps connector-init check
