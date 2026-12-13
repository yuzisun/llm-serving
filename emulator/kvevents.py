"""vLLM-compatible KV-cache event publisher (what llm-d-router's `pkg/kvevents` ZMQ subscriber consumes).

Wire format (vLLM `ZmqEventPublisher`): a ZMQ PUB socket bound on `tcp://*:<port>`; each message has three frames
    [topic, 8-byte big-endian sequence number, msgpack payload]
with topic `kv@<pod>@<model>` and payload `[timestamp, [event, ...], dp_rank]`, events as tagged arrays:
    ["BlockStored", [block_hash, ...], parent_hash | None, [token_id, ...], block_size, lora_id, medium, lora_name]
    ["BlockRemoved", [block_hash, ...], medium]
    ["AllBlocksCleared"]
The EPP recomputes its own block keys from token_ids, so the emulator's crc32 chain hashes only need to be stable ids
that link a block to its parent. Hash 0 means "no parent" to the consumer, so 0 is remapped.

Needs pyzmq and msgpack (only imported when events are enabled).
"""
import struct
import time

NO_ZERO = 1 << 32   # stand-in id for a crc32 block hash of 0 (crc32 values are < 2**32)


def hid(h):
    return h if h else NO_ZERO


def encode_events(raw, block_size, medium="GPU"):
    """Engine records -> vLLM event arrays. Consecutive stored blocks of one chain go in one BlockStored event."""
    out = []
    for ev in raw:
        if ev[0] == "stored":
            _, h, parent, toks = ev
            last = out[-1] if out else None
            if last and last[0] == "BlockStored" and parent is not None and last[1][-1] == hid(parent):
                last[1].append(hid(h))
                last[3].extend(toks)
            else:
                out.append(["BlockStored", [hid(h)], None if parent is None else hid(parent), list(toks), block_size,
                            None, medium, None])
        elif ev[0] == "removed":
            last = out[-1] if out else None
            if last and last[0] == "BlockRemoved":
                last[1].append(hid(ev[1]))
            else:
                out.append(["BlockRemoved", [hid(ev[1])], medium])
        elif ev[0] == "cleared":
            out.append(["AllBlocksCleared"])
    return out


class Publisher:
    def __init__(self, port, pod, model, block_size):
        import msgpack
        import zmq
        self._pack = msgpack.packb
        self.ctx = zmq.Context.instance()
        self.sock = self.ctx.socket(zmq.PUB)
        self.sock.setsockopt(zmq.SNDHWM, 100_000)
        self.sock.bind(f"tcp://*:{port}")
        self.topic = f"kv@{pod}@{model}".encode()
        self.block_size, self.seq = block_size, 0
        self.sent_events = 0

    def publish(self, raw):
        """Send one batch for these engine records (no-op if empty). Never blocks the engine loop."""
        events = encode_events(raw, self.block_size)
        if not events:
            return
        payload = self._pack([time.time(), events, None], use_bin_type=True)
        import zmq
        try:
            self.sock.send_multipart([self.topic, struct.pack(">Q", self.seq), payload], flags=zmq.NOBLOCK)
        except zmq.Again:
            pass          # subscriber too slow: drop (it sees the sequence gap)
        self.seq += 1
        self.sent_events += len(events)

    def skip(self):
        """Account for a batch that was not sent (fault injection), so the subscriber sees a gap."""
        self.seq += 1

    def close(self):
        self.sock.close(linger=0)
