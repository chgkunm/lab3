from util.controller import Client, App


class MyController(Client):

    def setup(self):
        # Overriding setup() (not start() -- Client/App has no start() hook;
        # App() only calls setup()/reset() when you pass -s/--setup or -r/--reset).
        #
        # We don't call super().setup() because the base implementation resets
        # a "smac" table and an "ingress.flood_mgid" register that don't exist
        # in switch.p4 -- register_reset would throw.
        print(f"[{self.sw}] provisioning L2 forwarding + ARP proxy")

        self.table_reset("dmac")
        self.table_reset("arp_table")

        for host in self.topo.get_hosts_connected_to(self.sw):
            mac  = self.topo.get_host_mac(host)
            ip   = self.topo.get_host_ip(host)
            port = self.topo.node_to_node_port_num(self.sw, host)

            # Plain L2 forwarding: frames addressed to this host's MAC go
            # out the port that connects s1 to that host.
            self.table_add("dmac", "forward", [mac], [port])

            # ARP proxy: an ARP request asking "who has <ip>?" gets answered
            # by the switch itself, claiming <mac> as the owner.
            self.table_add("arp_table", "send_arp_reply", [ip], [mac])


if __name__ == "__main__":
    c = App(MyController())