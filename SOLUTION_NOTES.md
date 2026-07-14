# What was already done vs. what I added

- **Task 1 (l2)**: reference code, untouched.
- **Task 2 (arp)**: was already fully implemented and looked correct as-is.
  Not touched.
- **Task 3 (calc)**: was already implemented, but had two bugs, now fixed:
  1. `switch.p4` declared `control no_checksum` twice -- this would not
     compile. Removed the duplicate.
  2. Non-calculator traffic had no forwarding path at all (egress_spec was
     left at its default), so it would effectively be dropped/misrouted.
     Added a standard `dmac` + `flood` L2 forwarding path (same pattern as
     `l2/switch.p4`) for any packet that isn't a calculator packet, plus a
     matching loop-prevention check in `egress`, plus a small
     `calc/controller.py` (didn't exist before) to provision the flood
     multicast group -- there wasn't one needed before since the calculator
     table is fully populated with `const entries` at compile time.
- **Task 4 (coll / AllReduce, §4)**: this was **not started** -- no
  `switch.p4` existed, `controller.py` was an empty stub, and `worker.py`
  had only `TODO`s. I designed and implemented the full thing:
  `coll/switch.p4`, `coll/controller.py`, `coll/worker.py`. Design and
  rationale (including a subtle sliding-window correctness issue I caught
  and fixed) are written up in `coll/README.md`.
- **Bonuses (§4.3)**: not attempted (more `AllReduce` ops, hierarchical
  AllReduce, ReduceScatter/AllGather). `coll/worker.py`'s `ReduceScatter`
  and `AllGather` raise `NotImplementedError`.

# Before you submit

- I have **not** been able to compile or run any of this (no `p4c` /
  mininet available in this environment) -- please build/run it yourself
  (`sudo python network.py <N>`, `sudo python controller.py -s`,
  `./run_workers.sh <N>` for the coll task) before the deadline, and watch
  `log/p4s.s1.log` for compile or runtime errors.
- Rename the top-level folder and zip it as `Lab1_GroupX.zip` (with your
  actual group number) per the submission instructions in the PDF.
- Remember you'll be individually quizzed on the implementation, including
  the parts I wrote for you here -- make sure you actually understand the
  streaming-aggregation design in `coll/README.md` (slot/version indexing,
  the duplicate-contribution bitmap, why the sliding window is bounded by
  `base_idx`, why the UDP checksum is zeroed) before the quiz.
