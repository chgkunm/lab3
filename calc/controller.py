from util import controller


class MyController(controller.Client):
    def __init__(self):
        # No topology.json is generated for the calc task's single-host
        # network in the same way as l2/arp, but network.py does produce
        # log/topology.json, so we can reuse the base Client as-is.
        super().__init__("s1", topo="log/topology.json")

    # Base Client.setup()/reset() already do exactly what we need for the
    # dmac + flood_mgid table/register we added to switch.p4 for handling
    # non-calculator traffic: reset both, create multicast group 1 over
    # every connected host port, and point flood_mgid at it.


if __name__ == "__main__":
    c = controller.App(MyController())
