"""Bundle the simulator sources the browser demo runs (docs/demo/sim-bundle.json: path -> file text).

    uv run python scripts/build_demo.py           # rewrite the bundle
    uv run python scripts/build_demo.py --check   # exit 1 if it is out of date (tests/test_demo.py runs this)
"""
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
OUT = ROOT / "docs/demo/sim-bundle.json"
FILES = ["bench/__init__.py", "bench/analyze.py", "bench/loadgen.py",
         "emulator/__init__.py", "emulator/model.py", "emulator/metrics.py", "emulator/server.py",
         "emulator/calibration.json", "router/__init__.py", "router/hashing.py", "router/ring.py", "router/bounded.py",
         "router/hotkey.py", "router/balanced.py", "sim/__init__.py", "sim/emusim.py", "sim/demo.py"]


def bundle():
    return json.dumps({f: (ROOT / f).read_text() for f in FILES}, indent=0, sort_keys=True) + "\n"


def main():
    text = bundle()
    if "--check" in sys.argv:
        if not OUT.exists() or OUT.read_text() != text:
            sys.exit(f"{OUT.relative_to(ROOT)} is out of date: run uv run python scripts/build_demo.py")
        return
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(text)
    print(f"wrote {OUT.relative_to(ROOT)} ({len(text) // 1024} KB)")


if __name__ == "__main__":
    main()
