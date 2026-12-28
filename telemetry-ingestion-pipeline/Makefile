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
