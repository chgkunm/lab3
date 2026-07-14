from util.controller import Client, App


class MyController(Client):

    def setup(self):

        print(f"[{self.sw}] provisioning L2 forwarding + ARP proxy")

        self.table_reset("dmac")
        self.table_reset("arp_table")

        for host in self.topo.get_hosts_connected_to(self.sw):
            mac  = self.topo.get_host_mac(host)
            ip   = self.topo.get_host_ip(host)
            port = self.topo.node_to_node_port_num(self.sw, host)

            self.table_add("dmac", "forward", [mac], [port])

            self.table_add("arp_table", "send_arp_reply", [ip], [mac])


if __name__ == "__main__":
    c = App(MyController())