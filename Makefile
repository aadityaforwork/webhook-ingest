.PHONY: up down reset test test-race logs

up:
	docker compose up -d --build

down:
	docker compose down

reset:
	docker compose down -v && docker compose up -d --build

test:
	go test ./...

test-race:
	docker compose run --rm tester

logs:
	docker compose logs -f app
