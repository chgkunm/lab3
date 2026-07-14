import argparse
import socket
import struct
import time

from util.collectives import Collectives, Test
from util.network import set_drop_prob, recv, send

# Must match switch.p4
COLL_PORT = 5555
MAX_VALUES = 8          # values per chunk / packet
NUM_SLOTS = 4            # logical slots on the switch (must be a power of 2)

# Sliding window: how many chunks a worker may have in flight at once.
# Must not exceed NUM_SLOTS, or two in-flight chunks could alias to the
# same physical slot on the switch before the first is retired.
WINDOW = NUM_SLOTS

TIMEOUT = 0.2            # seconds before we resend an unacked chunk
BUF_SIZE = 4096

COLL_DATA = 1
COLL_RESULT = 2

OP_SUM = 0  # the only op implemented in the dataplane

# "!BBBBIHH" + 8 signed ints = 12 + 32 = 44 bytes
_HDR_FMT = "!BBBBIHH" + "i" * MAX_VALUES
_HDR_LEN = struct.calcsize(_HDR_FMT)


def _pack(ptype, op, rank, world, chunk_id, count, values):
    padded = list(values) + [0] * (MAX_VALUES - len(values))
    return struct.pack(_HDR_FMT, ptype, op, rank, world, chunk_id, count, 0, *padded)


def _unpack(data):
    fields = struct.unpack(_HDR_FMT, data[:_HDR_LEN])
    ptype, op, rank, world, chunk_id, count, _pad = fields[:7]
    values = list(fields[7:])
    return {
        "ptype": ptype, "op": op, "rank": rank, "world": world,
        "chunk_id": chunk_id, "count": count, "values": values,
    }


class MyCollectives(Collectives):
    def __init__(self, rank, world):
        self.rank = rank
        self.world = world
        self._next_chunk_id = 0
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        self._sock.bind(("0.0.0.0", COLL_PORT))
        self._sock.settimeout(0.05)  # short poll interval; retransmits are timed separately

    def _send_chunk(self, chunk_id, values, op=OP_SUM):
        pkt = _pack(COLL_DATA, op, self.rank, self.world, chunk_id, len(values), values)
        send(self._sock, pkt, ("255.255.255.255", COLL_PORT))

    def AllReduce(self, input: list[int], output: list[int], op: str = "sum"):
        assert len(input), "input cannot be empty"
        assert len(input) == len(output), "input and output must have the same size"
        # Only SUM is implemented in the dataplane; other ops are a bonus.
        if op != "sum":
            raise NotImplementedError(f"AllReduce op={op!r} is not implemented")

        n = len(input)
        chunks = [input[i:i + MAX_VALUES] for i in range(0, n, MAX_VALUES)]
        num_chunks = len(chunks)

        base_id = self._next_chunk_id
        self._next_chunk_id += num_chunks

        done = [False] * num_chunks
        inflight = {}   # local_idx -> last_send_time
        next_send = 0
        base_idx = 0    # smallest idx not yet retired by THIS worker

        while not all(done):
            # Advance the window floor over any already-retired prefix.
            while base_idx < num_chunks and done[base_idx]:
                base_idx += 1

            # Keep the window full, but never let next_send run more than
            # WINDOW ahead of base_idx. This bound is what keeps the scheme
            # safe: a chunk can only be retired (by ANY rank) once the
            # switch has seen all N contributions, so no rank can ever be
            # sending chunk (base_idx + 2*NUM_SLOTS) -- which would alias
            # to the same physical switch slot as the still-pending
            # base_idx chunk -- while base_idx itself is still outstanding.
            while (next_send < num_chunks
                   and next_send < base_idx + WINDOW
                   and next_send not in inflight
                   and not done[next_send]):
                self._send_chunk(base_id + next_send, chunks[next_send])
                inflight[next_send] = time.time()
                next_send += 1

            try:
                payload, _addr = recv(self._sock, BUF_SIZE)
                f = _unpack(payload)
                if f["ptype"] == COLL_RESULT:
                    idx = f["chunk_id"] - base_id
                    if 0 <= idx < num_chunks and idx in inflight:
                        cnt = f["count"]
                        start = idx * MAX_VALUES
                        output[start:start + cnt] = f["values"][:cnt]
                        done[idx] = True
                        del inflight[idx]
            except socket.timeout:
                pass

            now = time.time()
            for idx, t0 in list(inflight.items()):
                if now - t0 > TIMEOUT:
                    self._send_chunk(base_id + idx, chunks[idx])
                    inflight[idx] = now

    def ReduceScatter(self, input: list[int], output: list[int]):
        assert len(input), "input cannot be empty"
        assert len(input) == (len(output) * self.world), "input size must be N * output size"
        # TODO: Implement me only if you attempt the bonus
        raise NotImplementedError

    def AllGather(self, input: list[int], output: list[int]):
        assert len(input), "input cannot be empty"
        assert len(output) == (len(input) * self.world), "input size must be N * input size"
        # TODO: Implement me only if you attempt the bonus
        raise NotImplementedError


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("rank", type=int)
    p.add_argument("world", type=int)
    args = p.parse_args()

    coll = MyCollectives(args.rank, args.world)

    Test.test_allreduce(coll, args.rank, args.world, 1)
    Test.test_allreduce(coll, args.rank, args.world, 7)
    Test.test_allreduce(coll, args.rank, args.world, MAX_VALUES)
    Test.test_allreduce(coll, args.rank, args.world, MAX_VALUES * 3 + 2)

    set_drop_prob(send=0.1, recv=0.1, seed=42 + args.rank)
    Test.test_allreduce(coll, args.rank, args.world, MAX_VALUES * 3 + 2)
