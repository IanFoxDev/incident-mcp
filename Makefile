LINT_IMAGE := golangci/golangci-lint:v2.14.0

.PHONY: test test-pg lab lab-test lab-down vet fmt lint build check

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
