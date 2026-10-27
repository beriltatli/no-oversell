COMPOSE  := docker compose -f deploy/docker-compose.yml
SERVICES := inventory order payment gateway
GOOS_VM  := linux
GOARCH_VM := $(shell go env GOARCH)

.PHONY: check unit integration build up down logs chaos bench

check: unit integration

unit:
	go vet ./...
	go test -count=1 ./...

integration: up
	go test -count=1 -tags integration -v -timeout 30m ./tests/integration/...

build:
	@mkdir -p deploy/bin
	@for s in $(SERVICES); do \
		CGO_ENABLED=0 GOOS=$(GOOS_VM) GOARCH=$(GOARCH_VM) go build -trimpath -o deploy/bin/$$s ./services/$$s || exit 1; \
	done

up: build
	$(COMPOSE) up -d --build --wait

down:
	$(COMPOSE) down -v

logs:
	$(COMPOSE) logs --tail=100

# Resumes: a cell with a result in results/phase4/chaos is not run again;
# delete the directory, or pass ARGS=-force, to start over.
chaos: up
	go build -o deploy/bin/chaos ./bench/cmd/chaos
	./deploy/bin/chaos $(ARGS)

# Built first and run directly: a compiler still running beside the
# measurement is host noise like any other.
bench: up
	go build -o deploy/bin/sweep ./bench/cmd/sweep
	./deploy/bin/sweep
