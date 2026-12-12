"""Deterministic 64-bit hash (never Python's salted hash())."""
import hashlib


def hash64(s: str) -> int:
    return int.from_bytes(hashlib.blake2b(s.encode(), digest_size=8).digest(), "big")
