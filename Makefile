.PHONY: bootstrap check test backend-check backend-integration frontend-check frontend-e2e reliability benchmark compose-up compose-down

bootstrap:
	python3 -m venv .venv
	.venv/bin/python -m pip install --upgrade pip
	.venv/bin/python -m pip install -e './backend[dev]'
	cd frontend && npm install

backend-check:
	cd backend && ../.venv/bin/ruff format --check .
	cd backend && ../.venv/bin/ruff check .
	cd backend && ../.venv/bin/mypy src tests
	cd backend && ../.venv/bin/pytest -m 'not integration' tests

backend-integration:
	docker compose --profile test up -d --wait postgres-test redis-test
	cd backend && RESILIO_TEST_DATABASE_URL=postgresql+asyncpg://resilio:resilio@localhost:55432/resilio_test RESILIO_TEST_REDIS_URL=redis://localhost:56379/0 ../.venv/bin/pytest -m integration tests/integration

frontend-check:
	cd frontend && npm run lint
	cd frontend && npm run typecheck
	cd frontend && npm run test:run
	cd frontend && npm run build

frontend-e2e:
	cd frontend && npm run test:e2e

reliability:
	.venv/bin/python -m resilio.reliability

benchmark:
	.venv/bin/python -m resilio.benchmark

check: backend-check frontend-check

test:
	cd backend && ../.venv/bin/pytest -m 'not integration' tests
	cd frontend && npm run test:run

compose-up:
	docker compose up --build -d

compose-down:
	docker compose down
