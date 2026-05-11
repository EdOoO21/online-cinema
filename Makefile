.PHONY: up down test aggregate export

up:
	docker compose up --build

down:
	docker compose down -v

test:
	docker compose --profile test up --build --abort-on-container-exit --exit-code-from integration-test integration-test

aggregate:
	curl -sS -X POST "http://localhost:8082/aggregate?date=$${DATE}"

export:
	curl -sS -X POST "http://localhost:8082/export?date=$${DATE}"
