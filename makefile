PROJECT_ROOT := $(shell pwd)
IMAGE_NAME := surl:latest
IMAGE_TAR_DIR := $(PROJECT_ROOT)/tmp
IMAGE_TAR := $(IMAGE_TAR_DIR)/surl.tar
REMOTE_TARGET ?= tsumida@192.168.0.120
REMOTE_DIR := /home/tsumida/image_cache
REMOTE_TAR := $(REMOTE_DIR)/$(notdir $(IMAGE_TAR))
SSH_PORT ?= 22
SCP_FLAGS ?= -O
SSH_FLAGS ?=
SUDO ?= sudo -n
KUBECTL := kubectl
NAMESPACE := test
IMPORT ?= 0
LOCAL_COMPOSE := $(PROJECT_ROOT)/docker-compose.yaml

pb:
	@buf generate -v

model:
	@cd $(PROJECT_ROOT)/tools/modelgen && GOCACHE=$(PROJECT_ROOT)/tmp/.gocache GOMODCACHE=$(PROJECT_ROOT)/tmp/.gomodcache go run .

ut:
	@go test -v -count=1 ./internal/...

build:
	@mkdir -p $(IMAGE_TAR_DIR)
	@docker build -t $(IMAGE_NAME) -f $(PROJECT_ROOT)/Dockerfile $(PROJECT_ROOT)
	@docker save $(IMAGE_NAME) -o $(IMAGE_TAR)
	@echo "saved image to $(IMAGE_TAR)"

upload:
	@test -f $(IMAGE_TAR) || (echo "missing $(IMAGE_TAR); run 'make build' first" && exit 1)
	@scp $(SCP_FLAGS) -q -P $(SSH_PORT) $(IMAGE_TAR) $(REMOTE_TARGET):$(REMOTE_TAR)
	@echo "uploaded image to $(REMOTE_TARGET):$(REMOTE_TAR)"

import: upload
	@ssh $(SSH_FLAGS) -p $(SSH_PORT) $(REMOTE_TARGET) "$(SUDO) k3s ctr images import $(REMOTE_TAR)"
	@echo "imported image on $(REMOTE_TARGET)"

mysql-up:
	@docker-compose -f $(LOCAL_COMPOSE) up -d mysql
	@echo "mysql is starting from $(LOCAL_COMPOSE)"

mysql-down:
	@docker-compose -f $(LOCAL_COMPOSE) stop mysql
	@echo "mysql stopped"

redis-up:
	@docker-compose -f $(LOCAL_COMPOSE) up -d redis
	@echo "redis is starting from $(LOCAL_COMPOSE)"

redis-down:
	@docker-compose -f $(LOCAL_COMPOSE) stop redis
	@echo "redis stopped"

dev-up:
	@docker-compose -f $(LOCAL_COMPOSE) up -d mysql redis jaeger surl
	@echo "dev env is up"

dev-down:
	@docker-compose -f $(LOCAL_COMPOSE) down
	@echo "dev env is down"

deploy-test:
ifeq ($(IMPORT),1)
	@$(MAKE) import
else
	@echo "IMPORT=0: skipping image import"
endif
	@$(KUBECTL) apply -f $(PROJECT_ROOT)/deploy/namespace.yaml
	@$(KUBECTL) -n $(NAMESPACE) apply -f $(PROJECT_ROOT)/deploy/jaeger-traefik.yaml
	@$(KUBECTL) -n $(NAMESPACE) apply -f $(PROJECT_ROOT)/deploy/surl.yaml

deploy-test-with-monitor: deploy-test
	@if $(KUBECTL) get crd servicemonitors.monitoring.coreos.com >/dev/null 2>&1; then \
		$(KUBECTL) -n $(NAMESPACE) apply -f $(PROJECT_ROOT)/deploy/surl-servicemonitor.yaml; \
	else \
		echo "ServiceMonitor CRD not found, skip surl-servicemonitor.yaml"; \
	fi
