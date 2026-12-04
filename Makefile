SHELL := /bin/bash
CLUSTER_NAME ?= pulse-stream
NAMESPACE ?= pulse-stream
HELM ?= $(shell command -v helm >/dev/null && helm version >/dev/null 2>&1 && echo helm || echo "mise x helm@3.16.2 -- helm")
KIND ?= $(shell command -v kind >/dev/null && kind version >/dev/null 2>&1 && echo kind || echo "mise x kind@0.33.0 -- kind")

.PHONY: build build-pipeline build-sample test-sample helm-lint kind-up kind-deploy kind-down status logs smoke

build: build-pipeline build-sample

build-pipeline:
	docker build -t pulse-stream:latest ./pipeline

build-sample:
	docker build -t pulse-stream-sample-app:latest ./sample-app

test-sample:
	cd sample-app && mvn -B test

helm-lint:
	$(HELM) lint helm/pulse-stream
	$(HELM) template pulse-stream helm/pulse-stream > /dev/null

kind-up:
	@if ! $(KIND) get clusters | grep -q "^$(CLUSTER_NAME)$$"; then \
		$(KIND) create cluster --name $(CLUSTER_NAME); \
	fi

kind-deploy: build kind-up
	$(KIND) load docker-image pulse-stream:latest --name $(CLUSTER_NAME)
	$(KIND) load docker-image pulse-stream-sample-app:latest --name $(CLUSTER_NAME)
	$(HELM) upgrade --install pulse-stream ./helm/pulse-stream \
		--namespace $(NAMESPACE) --create-namespace \
		--wait --timeout 5m

kind-down:
	$(KIND) delete cluster --name $(CLUSTER_NAME)

status:
	kubectl -n $(NAMESPACE) get pods,svc -o wide

logs:
	kubectl -n $(NAMESPACE) logs -l app.kubernetes.io/component=pipeline --tail=50 -f

port-forward:
	kubectl -n $(NAMESPACE) port-forward svc/pulse-stream 4000:4000
