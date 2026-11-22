.PHONY: setup proto test up down demo
setup:   ## local venv + deps + stubs
	python -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt && ./scripts/gen_proto.sh
proto:
	./scripts/gen_proto.sh
test:
	python -m pytest -q
up:      ## full stack: DynamoDB Local + Redis + ledger (gRPC) + payments (HTTP)
	docker compose up --build -d
down:
	docker compose down
demo:
	./scripts/demo.sh
