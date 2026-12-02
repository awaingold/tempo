# Connection string for the test database created by docker-compose.yml
export TEMPO_TEST_DATABASE_URL ?= postgres://tempo:tempo@localhost:5432/tempo?sslmode=disable

.PHONY: db test race fmt vet

db:            ## start local Postgres
	docker compose up -d --wait db

test: db       ## run all tests
	go test ./... -count=1

race: db       ## run all tests with the race detector (what CI does)
	go test ./... -count=1 -race

fmt:
	gofmt -l -w .

vet:
	go vet ./...
