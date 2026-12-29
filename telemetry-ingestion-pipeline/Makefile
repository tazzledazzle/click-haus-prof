COMPOSE := docker compose -f deploy/compose/compose.yaml

.PHONY: test integration up down ingester bench query

test:
	go test -race ./...

integration: ## needs the ClickHouse container from `make up`
	CLICKHOUSE_ADDR=localhost:19000 go test -count=1 -tags integration ./...

up:
	$(COMPOSE) up -d

down: ## stops containers, keeps volumes
	$(COMPOSE) down

ingester:
	CLICKHOUSE_PASSWORD=gbj go run ./cmd/ingester

bench:
	go run ./cmd/genbuild -rate $(or $(RATE),1000) -duration $(or $(DURATION),30s)

query:
	$(COMPOSE) exec clickhouse clickhouse-client --user gbj --password gbj -d telemetry \
	  -q "SELECT outcome, sum(cnt) FROM action_counters GROUP BY outcome ORDER BY outcome"

# --- Kubernetes (kind) ---
TF       := terraform -chdir=terraform/envs/kind
KCFG     := $(CURDIR)/terraform/envs/kind/kubeconfig
HELM     := helm --kubeconfig $(KCFG) upgrade --install
CLUSTER  := gbj

.PHONY: image kind-up kind-load kind-install argo-up grafana kind-down

image:
	docker build -t gbj:dev .

kind-up: ## cluster and Argo CD
	$(TF) init -input=false
	$(TF) apply -input=false

# `kind load` fails when the CLI is older than the node image, so import directly.
kind-load: image
	docker save gbj:dev | docker exec -i $(CLUSTER)-control-plane ctr -n k8s.io images import -

kind-install: kind-load ## install with Helm, without Argo CD (do not mix with argo-up)
	$(HELM) strimzi strimzi-kafka-operator --repo https://strimzi.io/charts/ --version 1.4.0 -n gbj --create-namespace --wait
	$(HELM) chop altinity-clickhouse-operator --repo https://helm.altinity.com --version 0.28.1 -n gbj --wait
	$(HELM) monitoring kube-prometheus-stack --repo https://prometheus-community.github.io/helm-charts --version 96.11.1 \
	  -n monitoring --create-namespace -f deploy/env/kind/values-monitoring.yaml --wait --timeout 10m
	$(HELM) kafka charts/kafka -n gbj
	$(HELM) clickhouse charts/clickhouse-app -n gbj --timeout 15m
	$(HELM) collector charts/collector -n gbj
	$(HELM) ingester charts/ingester -n gbj
	$(HELM) dashboards charts/dashboards -n monitoring

argo-up: ## let Argo CD deploy from GitHub; push the code first
	$(TF) apply -input=false -var root_app_enabled=true

grafana: ## http://localhost:13000, admin / gbj
	kubectl --kubeconfig $(KCFG) -n monitoring port-forward svc/monitoring-grafana 13000:80

kind-down: ## deletes the cluster and all its data
	$(TF) destroy -input=false
