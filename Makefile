LINT_IMAGE := golangci/golangci-lint:v2.14.0

.PHONY: test test-pg test-mongo lab lab-test lab-down vet fmt lint build check

test:
	go test -race ./...

# test-pg runs the PostgreSQL tests against a throwaway server: PG=14 to 18.
PG ?= 18
test-pg:
	docker rm -f incident-mcp-test-pg >/dev/null 2>&1 || true
	docker run -d --name incident-mcp-test-pg -p 55432:5432 -e POSTGRES_PASSWORD=postgres postgres:$(PG) \
		-c shared_preload_libraries=pg_stat_statements -c compute_query_id=on >/dev/null
	until docker exec incident-mcp-test-pg pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1; do sleep 1; done
	INCIDENT_MCP_REQUIRE_DB=1 INCIDENT_MCP_TEST_PG=postgres://postgres:postgres@127.0.0.1:55432/postgres \
		go test -race -count=1 ./internal/postgres ./cmd/...; \
		status=$$?; docker rm -f incident-mcp-test-pg >/dev/null; exit $$status

# test-mongo runs the MongoDB tests against a throwaway one-node replica set with
# authentication on: MONGO=6.0, 7.0 or 8.0.
MONGO ?= 8.0
MONGO_PORT ?= 55470
test-mongo:
	docker rm -f incident-mcp-test-mongo >/dev/null 2>&1 || true
	docker run -d --name incident-mcp-test-mongo -p $(MONGO_PORT):27017 \
		-e MONGO_INITDB_ROOT_USERNAME=root -e MONGO_INITDB_ROOT_PASSWORD=root --entrypoint bash mongo:$(MONGO) \
		-c 'openssl rand -base64 756 > /tmp/key && chmod 400 /tmp/key && chown mongodb /tmp/key && exec docker-entrypoint.sh mongod --replSet rs0 --keyFile /tmp/key --bind_ip_all' >/dev/null
	until docker exec incident-mcp-test-mongo mongosh -u root -p root --quiet --eval 'db.adminCommand({ping: 1}).ok' 2>/dev/null | grep -q 1; do sleep 1; done
	docker exec incident-mcp-test-mongo mongosh -u root -p root --quiet --eval \
		'rs.initiate({_id: "rs0", members: [{_id: 0, host: "127.0.0.1:27017"}]}); while (!db.hello().isWritablePrimary) sleep(200)' >/dev/null
	INCIDENT_MCP_REQUIRE_MONGO=1 INCIDENT_MCP_TEST_MONGO='mongodb://root:root@127.0.0.1:$(MONGO_PORT)/?directConnection=true' \
		go test -race -count=1 ./internal/mongodb; \
		status=$$?; docker rm -f incident-mcp-test-mongo >/dev/null; exit $$status

# lab starts the incident lab, lab-test breaks it and checks what incident-mcp finds.
LAB := docker compose -f examples/incident-lab/compose.yaml
lab:
	$(LAB) up -d --build --wait
lab-test:
	INCIDENT_MCP_LAB=1 go test -count=1 -v ./examples/incident-lab/e2e
lab-down:
	$(LAB) down -v

vet:
	go vet ./...

fmt:
	gofmt -w .

lint:
	docker run --rm -v $(CURDIR):/src -w /src $(LINT_IMAGE) golangci-lint run

build:
	go build -o bin/incident-mcp ./cmd/incident-mcp

check: vet test lint
