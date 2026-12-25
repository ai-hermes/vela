# Vela lab deployment helper.
#
# Works from any directory:
#   make -f control-plane/deploy/Makefile help
#   make -f control-plane/deploy/Makefile deploy \
#     IMAGE_REGISTRY=ai-insight-cr-cn-beijing.cr.volces.com/ IMAGE_PREFIX=/container
#
# All variables can be overridden on the command line or via the environment.

SHELL := /bin/bash

DEPLOY_DIR := $(patsubst %/,%,$(dir $(abspath $(lastword $(MAKEFILE_LIST)))))
SCRIPTS := $(DEPLOY_DIR)/scripts

CONTEXT ?= kind-substrate
NAMESPACE ?= vela-control-plane
CP_IMAGE ?=
IMAGE_REGISTRY ?=
IMAGE_PREFIX ?=
CONSOLE_IMAGE ?= ghcr.io/ai-hermes/vela-console:main
GATEWAY_IMAGE ?= nginx:1.27-alpine
PROM_IMAGE ?= prometheus:v3.15.1@sha256:d445d1806b38f85b5c394a1b87f94113fde0473b45245922c2e8b1bd41fa68ae
TLS_CERT_DIR ?= /root/workspace/vela-deploy/secrets/tls
TIMEOUT ?= 180s
BACKUP_DIR ?= /root/workspace/vela-deploy/backup
APPLY ?= 0
GC_FLAGS ?= --keep-latest
EXTRA_ARGS ?=

KUBECTL := kubectl --context $(CONTEXT)
DEPLOY_ALL := $(SCRIPTS)/deploy-all.sh
IMAGE_FLAGS = $(if $(IMAGE_REGISTRY),--image-registry "$(IMAGE_REGISTRY)",) \
	$(if $(IMAGE_PREFIX),--image-prefix "$(IMAGE_PREFIX)",)
DEPLOY_FLAGS = --context "$(CONTEXT)" --namespace "$(NAMESPACE)" \
	--console-image "$(CONSOLE_IMAGE)" --gateway-image "$(GATEWAY_IMAGE)" \
	--prometheus-image "$(PROM_IMAGE)" --tls-cert-dir "$(TLS_CERT_DIR)" \
	--timeout "$(TIMEOUT)" $(IMAGE_FLAGS)

.PHONY: deploy deploy-control-plane deploy-console deploy-ops \
	backup restore-drill rotate-admin-token gc-registry help

deploy:
	$(DEPLOY_ALL) $(DEPLOY_FLAGS) $(if $(CP_IMAGE),--control-plane-image "$(CP_IMAGE)",) $(EXTRA_ARGS)

deploy-control-plane:
	$(DEPLOY_ALL) $(DEPLOY_FLAGS) $(if $(CP_IMAGE),--control-plane-image "$(CP_IMAGE)",) \
		--skip-console --skip-gateway --skip-monitoring $(EXTRA_ARGS)

deploy-console:
	$(DEPLOY_ALL) $(DEPLOY_FLAGS) --skip-control-plane \
		--skip-gateway --skip-monitoring $(EXTRA_ARGS)

deploy-ops:
	$(DEPLOY_ALL) $(DEPLOY_FLAGS) --skip-control-plane \
		--skip-console $(EXTRA_ARGS)

backup:
	$(SCRIPTS)/backup-postgres.sh --context "$(CONTEXT)" --namespace "$(NAMESPACE)" \
		--dir "$(BACKUP_DIR)" $(EXTRA_ARGS)

restore-drill:
	@latest="$$(find "$(BACKUP_DIR)" -maxdepth 1 -type f -name 'vela-*.dump' 2>/dev/null | LC_ALL=C sort | tail -n 1)"; \
	if [ -z "$$latest" ]; then \
		echo "ERROR: no vela-*.dump backup found in $(BACKUP_DIR)" >&2; \
		exit 2; \
	fi; \
	echo "==> restore drill using $$latest"; \
	$(SCRIPTS)/restore-postgres.sh --drill "$$latest" \
		--context "$(CONTEXT)" --namespace "$(NAMESPACE)" $(EXTRA_ARGS)

rotate-admin-token:
	$(SCRIPTS)/rotate-admin-token.sh --apply \
		--context "$(CONTEXT)" --namespace "$(NAMESPACE)" $(EXTRA_ARGS)

gc-registry:
	$(SCRIPTS)/gc-registry.sh $(GC_FLAGS) \
		$(if $(filter 1,$(APPLY)),--apply,--dry-run) $(EXTRA_ARGS)

help:
	@echo "Vela deploy Makefile (paths resolve from $(DEPLOY_DIR))"
	@echo ""
	@echo "Targets:"
	@echo "  deploy                 full deploy: postgres/redis StatefulSets + migration -> control-plane -> console -> gateway/TLS -> monitoring"
	@echo "  deploy-control-plane   control-plane base (StatefulSets postgres/redis) + migration Job + app rollouts"
	@echo "  deploy-console         console Deployment/Service/NetworkPolicy only"
	@echo "  deploy-ops             gateway/TLS + vela-monitoring Prometheus"
	@echo "  backup                 pg_dump backup (scripts/backup-postgres.sh)"
	@echo "  restore-drill          restore newest backup in BACKUP_DIR into a temp DB (--drill)"
	@echo "  rotate-admin-token     rotate admin token and roll control-plane-api (--apply)"
	@echo "  gc-registry            registry tag GC (dry-run by default; APPLY=1 to delete)"
	@echo "  help                   this help"
	@echo ""
	@echo "Variables (override on the command line):"
	@echo "  CONTEXT=$(CONTEXT)"
	@echo "  NAMESPACE=$(NAMESPACE)"
	@echo "  IMAGE_REGISTRY=$(IMAGE_REGISTRY)"
	@echo "  IMAGE_PREFIX=$(IMAGE_PREFIX)"
	@echo "  CP_IMAGE=$(CP_IMAGE)"
	@echo "  CONSOLE_IMAGE=$(CONSOLE_IMAGE)"
	@echo "  GATEWAY_IMAGE=$(GATEWAY_IMAGE)"
	@echo "  PROM_IMAGE=$(PROM_IMAGE)"
	@echo "  TLS_CERT_DIR=$(TLS_CERT_DIR)"
	@echo "  TIMEOUT=$(TIMEOUT)"
	@echo "  BACKUP_DIR=$(BACKUP_DIR)"
	@echo "  APPLY=$(APPLY)            (gc-registry: 1 adds --apply, default dry-run)"
	@echo "  GC_FLAGS=$(GC_FLAGS)"
	@echo "  EXTRA_ARGS=$(EXTRA_ARGS)  (e.g. EXTRA_ARGS=--dry-run)"
