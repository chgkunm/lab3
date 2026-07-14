from util import controller


class CollController(controller.Client):
    # Registers private to the coll_agg control that also need to be wiped
    # on reset(). All names are unique in the program so the short form
    # works (see util/controller.py / l2/README.md on name resolution).
    COLL_REGS = [
        "coll_mgid",
        "reg_tag", "reg_ncontrib", "reg_bitmap", "reg_count",
        "reg_v0", "reg_v1", "reg_v2", "reg_v3",
        "reg_v4", "reg_v5", "reg_v6", "reg_v7",
    ]

    def reset(self):
        super().reset()  # clears dmac, flood_mgid register, multicast group 1
        for name in self.COLL_REGS:
            self.register_reset(name)

    def setup(self):
        # super().setup() resets, then provisions:
        #   - multicast group 1 with every worker-facing port (setup_flood)
        #   - the "ingress.flood_mgid" register -> 1
        #   - static dmac forwarding entries for every worker (setup_mac)
        # which is exactly the L2 forwarding + broadcast group the coll
        # switch needs for ordinary traffic. We just point coll_mgid at the
        # same group so RESULT packets get broadcast to all workers too.
        super().setup()
        self.register_write("coll_mgid", 0, 1)
        n = len(self.topo.get_hosts_connected_to(self.sw))
        print(f"[{self.sw}] coll aggregator ready ({n} workers)")


if __name__ == "__main__":
    c = controller.App(CollController())
