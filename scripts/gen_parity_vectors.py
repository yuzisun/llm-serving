"""Generate testdata/parity.json: golden vectors shared by the Python and Go routers.

    uv run python scripts/gen_parity_vectors.py          # rewrite the file
    uv run python scripts/gen_parity_vectors.py --check  # exit 1 if it is out of date

64-bit values are strings: JSON numbers lose precision above 2**53.
"""
import json
import random
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from router.bounded import BoundedLoadRouter  # noqa: E402
from router.hashing import hash64  # noqa: E402

OUT = Path(__file__).resolve().parent.parent / "testdata" / "parity.json"
VNODES, LOAD_FACTOR = 100, 1.25


def build() -> dict:
    hash_inputs = ["", "a", "k0", "k1999", "r1#0", "r1#99", "hotkey", "ключ", "x" * 300]
    hashes = [{"in": s, "out": str(hash64(s))} for s in hash_inputs]

    r = BoundedLoadRouter(vnodes=VNODES, load_factor=LOAD_FACTOR)
    ops = []

    def add(node, w):
        r.add_node(node, w)
        ops.append({"op": "add", "node": node, "weight": w})

    for n, w in [("r1", 1), ("r2", 1), ("r3", 1), ("r4", 2)]:
        add(n, w)

    rng = random.Random(7)
    keys = [f"k{i}" for i in range(300)]
    live: list[str] = []
    nxt = 0
    for step in range(3000):
        if step == 1000:
            ops.append({"op": "remove", "node": "r2"})
            r.remove_node("r2")
        elif step == 2000:
            add("r2", 1)  # same name comes back: old requests must not decrement it
        elif step == 2400:
            add("r5", 1)
        elif live and rng.random() < 0.45:
            rid = live.pop(rng.randrange(len(live)))
            r.release(rid)
            ops.append({"op": "release", "id": rid})
        else:
            rid = f"q{nxt}"
            nxt += 1
            key = keys[min(int(rng.paretovariate(1.2)) - 1, len(keys) - 1)] if rng.random() < 0.6 else rng.choice(keys)
            home = r.route(key)
            node = r.acquire(rid, key)
            live.append(rid)
            ops.append({"op": "acquire", "id": rid, "key": key, "home": home, "node": node})
    return {
        "vnodes": VNODES,
        "load_factor": LOAD_FACTOR,
        "hashes": hashes,
        "ops": ops,
        "final_loads": {n: r.load(n) for n in sorted(r.nodes)},
    }


def main():
    text = json.dumps(build(), indent=1) + "\n"
    if "--check" in sys.argv:
        sys.exit(0 if OUT.exists() and OUT.read_text() == text else 1)
    OUT.parent.mkdir(exist_ok=True)
    OUT.write_text(text)
    print(f"wrote {OUT} ({len(text)} bytes)")


if __name__ == "__main__":
    main()
