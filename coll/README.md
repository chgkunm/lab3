# Task 3: In-network AllReduce

## Protocol

A custom L5 header sits directly on UDP (dst port `COLL_PORT = 5555`), sent
by workers to the IPv4 broadcast address. The switch is the only thing that
ever inspects UDP port 5555; it doesn't matter that the L3/L4 destination
isn't really "the switch" (it has no IP stack) -- every packet must pass
through it anyway since it's the only device workers are linked to.

Header (44 bytes, see `switch.p4` for the exact bit layout and `worker.py`'s
`_HDR_FMT` for the matching `struct` format):

```
ptype (1B)  op (1B)  rank (1B)  world (1B)  chunk_id (4B)  count (2B)  pad (2B)
val0 .. val7  (4B each, signed, up to MAX_VALUES=8 values per packet)
```

* `ptype`: `DATA` (worker -> switch) or `RESULT` (switch -> all workers).
* `chunk_id`: a globally increasing counter each worker keeps across *all*
  of its `AllReduce` calls (it's never reset). Since ranks call collectives
  in lockstep with equal-length vectors, every rank means the same thing by
  a given `chunk_id`.
* `count`: how many of the (zero-padded) value lanes are meaningful, for the
  last, possibly-partial chunk of a vector.

## Switch-side aggregation (streaming, double-buffered, multi-slot)

`NUM_SLOTS = 4` logical slots, each with 2 physical versions (double
buffering) = 8 physical register slots. `chunk_id` maps to a physical slot
via `((chunk_id % NUM_SLOTS) * 2) + ((chunk_id / NUM_SLOTS) % 2)`.

Each physical slot remembers: the `chunk_id` it currently holds (its "tag"),
a bitmap of which ranks have already contributed to it, how many *distinct*
ranks have contributed, and the running per-lane sums.

* A new `chunk_id` for a physical slot resets the accumulator to just that
  contribution.
* A repeat contribution from a rank that's already in the bitmap (i.e. a
  retransmit) is **not** re-added -- this is what makes retransmission safe.
* Once a slot's contributor count reaches `world`, the packet is turned
  in-place into a `RESULT` (payload rewritten, UDP checksum zeroed since we
  don't recompute it) and broadcast to *every* worker port via a multicast
  group -- including the sender, unlike a normal L2 flood.
* If a worker's copy of a `RESULT` is lost, it just resends its `DATA` for
  that `chunk_id`. Since the slot is still tagged with that id and the
  rank's bit is already set, the switch skips re-aggregating and just
  rebroadcasts the cached result. No separate "please resend" message type
  is needed.

Non-collective traffic (anything not a `DATA` packet on port 5555) is
handled with plain L2 dst-mac forwarding + flooding, same as `l2/switch.p4`.

## Worker-side pipelining

Each `AllReduce` call splits the vector into `MAX_VALUES`-sized chunks and
keeps up to `WINDOW = NUM_SLOTS` chunks in flight at once, tracked as
`(local_idx -> last_send_time)`. A per-chunk socket-level timeout (`0.2s`)
triggers a retransmit of that one chunk.

**Important:** the window is capped relative to the oldest chunk *this
worker* hasn't yet retired (`base_idx`), not just by the raw in-flight
count. This is required for correctness: a chunk can only be retired by any
rank once the switch has seen contributions from all `N` ranks, so as long
as every rank obeys this same local rule, nobody can ever be sending a
chunk `2*NUM_SLOTS` ahead of a still-pending one -- which is exactly the
distance at which two chunks alias to the same physical switch slot and
would otherwise silently corrupt an in-progress aggregation.

## Requirements coverage (see assignment §4.1)

* Works for any `N` (including 1) -- completion just checks `ncontrib >= world`.
* Chunk size (`MAX_VALUES = 8`) > 1, and inputs of any length (last chunk is
  partial, handled via `count`).
* Window size > 1 (`WINDOW = NUM_SLOTS = 4`), multi-slot (not just 1 in
  flight).
* Resilient to loss in both directions via the `send`/`recv` wrappers from
  `util/network.py` plus retransmission + duplicate-safe aggregation.
* No assumption about arrival order (dedup is per-rank via the bitmap, not
  order-dependent).
* Multiple sequential `AllReduce` calls work without a switch reset, since
  `chunk_id` keeps increasing across calls.

## Known limitations / not attempted

* Only `SUM` is implemented in the dataplane (the `MIN`/`MAX`/`AVG` bonus,
  hierarchical AllReduce, and ReduceScatter/AllGather bonuses are not
  attempted -- `ReduceScatter`/`AllGather` raise `NotImplementedError`).
* Up to 32 workers are supported (the per-slot contributor bitmap is 32
  bits wide).
* `NUM_SLOTS` must stay a power of two (the switch uses bitmasking, not a
  real modulo, to compute the slot index).

## Running

```bash
# terminal 1
sudo python network.py <N>

# terminal 2, once mininet is up
sudo python controller.py -s

# terminal 3
./run_workers.sh <N>
# or, from the mininet CLI: mx h1 python worker.py 0 <N>  (etc. per rank)
```

Worker logs land in `log/workerN.log`. `worker.py`'s `__main__` runs the
`Test.test_allreduce` helper over a few sizes, then re-runs one more size
with simulated 10% send/recv drop probability.
