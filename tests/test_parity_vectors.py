import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def test_committed_parity_vectors_are_current():
    """The Go router replays testdata/parity.json; it must match what the Python router produces."""
    r = subprocess.run([sys.executable, "scripts/gen_parity_vectors.py", "--check"], cwd=ROOT)
    assert r.returncode == 0, "run: uv run python scripts/gen_parity_vectors.py"
