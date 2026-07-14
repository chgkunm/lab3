import sys
import os

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from util import controller

class CollController(controller.Client):
    def setup(self):
        self.reset()
        self.setup_flood()

        hosts = self.topo.get_hosts_connected_to(self.sw)
        ports = [self.topo.node_to_node_port_num(self.sw, host) for host in hosts]
        
        for host, port in zip(hosts, ports):
            mac = self.topo.get_host_mac(host)
            ip = self.topo.get_host_ip(host)
            
            self.table_set("dmac", "forward", [mac], [port])
            
            if self.have_table("arp_table"):
                self.table_set("arp_table", "arp_reply", [ip], [mac])

    def reset(self):
        super().reset()
        if self.have_table("arp_table"):
            self.table_reset("arp_table")

if __name__ == "__main__":
    c = controller.App(CollController())