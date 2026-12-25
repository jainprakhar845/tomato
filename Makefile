# Defaults for the docker compose stack and for the application on the host.
#
# docker-compose.yml reads the POSTGRES_* and REDIS_PORT variables, and
# DATABASE_URL, REDIS_ADDR and the TOMATO_TEST_* variables are derived from
# them. `make up`, `make migrate` and `make test` therefore always target the
# same stack. Any value can be overridden from the shell environment or on the
# command line (for example `make migrate DATABASE_URL=...`): `?=` only fills
# in a value that is not already set.

POSTGRES_USER     ?= tomato
POSTGRES_PASSWORD ?= tomato
POSTGRES_DB       ?= tomato
POSTGRES_PORT     ?= 5432
REDIS_PORT        ?= 6379

DATABASE_URL             ?= postgres://$(POSTGRES_USER):$(POSTGRES_PASSWORD)@localhost:$(POSTGRES_PORT)/$(POSTGRES_DB)?sslmode=disable
REDIS_ADDR               ?= localhost:$(REDIS_PORT)
TOMATO_TEST_DATABASE_URL ?= $(DATABASE_URL)
TOMATO_TEST_REDIS_ADDR   ?= $(REDIS_ADDR)

export POSTGRES_USER POSTGRES_PASSWORD POSTGRES_DB POSTGRES_PORT REDIS_PORT
export DATABASE_URL REDIS_ADDR TOMATO_TEST_DATABASE_URL TOMATO_TEST_REDIS_ADDR

.PHONY: up down migrate test fmt vet

up:
	docker compose up -d --wait

down:
	docker compose down

# Applies pending migrations to DATABASE_URL (the compose stack by default).
migrate:
	go run ./cmd/tomato --migrate

# Runs the whole suite against TOMATO_TEST_DATABASE_URL and
# TOMATO_TEST_REDIS_ADDR (the compose stack by default).
test:
	go test -race ./...

fmt:
	gofmt -l .

vet:
	go vet ./...
