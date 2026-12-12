.PHONY: guard test sim1 compare epp-test epp-build

guard:
	@scripts/guard-context.sh

test:
	uv run pytest -q

sim1:
	uv run python -m sim.sim1

compare:
	uv run python -m sim.compare

epp-test:
	cd epp-plugin && go test -race ./...

epp-build:
	cd epp-plugin && go build -o ../bin/llm-serving-epp .
