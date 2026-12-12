BIN ?= .venv/bin

.PHONY: test lint demo-local
test:
	$(BIN)/pytest -m 'not aws and not paid and not emulator'

lint:
	$(BIN)/ruff check .
	$(BIN)/ruff format --check .

demo-local:
	$(BIN)/agentinfra demo --fixture safe --provider mock --output out/safe.json
	$(BIN)/agentinfra demo --fixture unsafe --provider mock --output out/unsafe.json
