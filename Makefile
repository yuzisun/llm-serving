.PHONY: guard test sim1 compare

guard:
	@scripts/guard-context.sh

test:
	uv run pytest -q

sim1:
	uv run python -m sim.sim1

compare:
	uv run python -m sim.compare
