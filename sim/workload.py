"""Seeded request workload: one hot key plus a Zipf tail, Poisson arrivals."""
import random
from bisect import bisect_left
from dataclasses import dataclass
from itertools import accumulate


@dataclass(frozen=True)
class Arrival:
    time: float
    key: str


def make_keys(n_keys: int) -> list[str]:
    return [f"k{i}" for i in range(n_keys)]


def generate(n: int, rate: float, seed: int = 0, n_keys: int = 2000,
             hot_share: float = 0.25, zipf_s: float = 1.1) -> list[Arrival]:
    """`hot_share` of traffic goes to k0; the rest is Zipf(s) over k1..k{n_keys-1}."""
    rng = random.Random(seed)
    keys = make_keys(n_keys)
    cum = list(accumulate(1.0 / (r ** zipf_s) for r in range(1, n_keys)))
    total = cum[-1]
    out, t = [], 0.0
    for _ in range(n):
        t += rng.expovariate(rate)
        if rng.random() < hot_share:
            key = keys[0]
        else:
            key = keys[1 + bisect_left(cum, rng.random() * total)]
        out.append(Arrival(t, key))
    return out
