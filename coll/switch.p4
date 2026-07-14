#include <core.p4>
#include <v1model.p4>

const bit<16> ETH_TYPE_ARP = 0x0806;
const bit<16> ARP_REQUEST = 1;
const bit<16> ARP_REPLY   = 2;

header ethernet_t {
    bit<48> dstAddr;
    bit<48> srcAddr;
    bit<16> etherType;
}

header arp_t {
    bit<16> htype;     // Hardware type
    bit<16> ptype;     // Protocol type
    bit<8>  hlen;      // Hardware address length
    bit<8>  plen;      // Protocol address length
    bit<16> oper;      // Operation (1 for request, 2 for reply)
    bit<48> sha;       // Sender hardware address (MAC)
    bit<32> spa;       // Sender protocol address (IP)
    bit<48> tha;       // Target hardware address (MAC)
    bit<32> tpa;       // Target protocol address (IP)
}

struct headers_t {
    ethernet_t eth;
    arp_t      arp;
}

struct metadata_t {
    bit<1> is_arp_reply;
}

parser parse(packet_in pkt, out headers_t hdr,
             inout metadata_t meta, inout standard_metadata_t std) {
    state start {
        pkt.extract(hdr.eth);
        transition select(hdr.eth.etherType) {
            ETH_TYPE_ARP: parse_arp;
            default: accept;
        }
    }
    state parse_arp {
        pkt.extract(hdr.arp);
        transition accept;
    }
}

control ingress(inout headers_t hdr,
                inout metadata_t meta, inout standard_metadata_t std) {
    
    register<bit<16>>(1) flood_mgid;

    action _drop() {
        mark_to_drop(std);
    }

    action forward(bit<9> port) {
        std.egress_spec = port;
    }

    action flood() {
        bit<16> mgid = 0;
        flood_mgid.read(mgid, 0);
        std.mcast_grp = mgid;
    }

    action arp_reply(bit<48> mac) {
        // Swap Ethernet addresses
        hdr.eth.dstAddr = hdr.eth.srcAddr;
        hdr.eth.srcAddr = mac;
        
        // Convert ARP request into ARP reply
        hdr.arp.oper = ARP_REPLY;
        
        // Store sender hardware addresses
        hdr.arp.tha = hdr.arp.sha;
        hdr.arp.sha = mac;
        
        // Safe IP swap using a temporary variable
        bit<32> temp_tpa = hdr.arp.tpa;
        hdr.arp.tpa = hdr.arp.spa;
        hdr.arp.spa = temp_tpa;
        
        // Loop back packet to the ingress interface
        std.egress_spec = std.ingress_port;
        meta.is_arp_reply = 1;
    }

    table dmac {
        key = {
            hdr.eth.dstAddr: exact;
        }
        actions = {
            forward;
            flood;
            _drop;
        }
        default_action = flood;
    }

    // ARP proxy table matching target protocol IP address
    table arp_table {
        key = {
            hdr.arp.tpa: exact;
        }
        actions = {
            arp_reply;
            _drop;
        }
    }

    apply {
        meta.is_arp_reply = 0;
        if (hdr.eth.isValid()) {
            if (hdr.arp.isValid() && hdr.arp.oper == ARP_REQUEST) {
                if (arp_table.apply().hit) {
                    // Handled by dynamic ARP proxy
                } else {
                    dmac.apply();
                }
            } else {
                dmac.apply();
            }
        } else {
            _drop();
        }
    }
}

control egress(inout headers_t hdr,
               inout metadata_t meta, inout standard_metadata_t std) {
    apply {
        if (meta.is_arp_reply == 0 && std.egress_spec == std.ingress_port) {
            mark_to_drop(std);
        }
    }
}

control deparse(packet_out pkt, in headers_t hdr) {
    apply {
        pkt.emit(hdr.eth);
        pkt.emit(hdr.arp);
    }
}

control no_checksum(inout headers_t hdr, inout metadata_t meta) { apply {  } }

V1Switch(parse(),no_checksum(),ingress(),egress(),no_checksum(),deparse()) main;