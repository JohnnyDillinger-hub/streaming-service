
.PHONY: test up down itest

test:
	go test ./...

up:
	docker compose up -d --build

down:
	docker compose down -v

itest:
	./scripts/integration_test.sh test 15
