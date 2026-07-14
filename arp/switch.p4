#include <core.p4>
#include <v1model.p4>

// Extend an L2 switch with ARP resolution support.
//
// Design:
//   - dmac table:      ethernet.dstAddr -> forward out a given port (plain L2 fwd)
//   - arp_table:       arp.dstIP (the address being resolved) -> that host's MAC
//                       Used to turn an ARP request into an ARP reply in the
//                       data plane and send it back out the ingress port.

const bit<16> ETH_TYPE_ARP = 0x0806;
const bit<16> ARP_REQUEST = 1;
const bit<16> ARP_REPLY   = 2;
const bit<32> PKT_INSTANCE_TYPE_REPLICATION = 5;

header ethernet_t {
  bit<48> dstAddr;
  bit<48> srcAddr;
  bit<16> etherType;
}

header arp_t {
  bit<16> hwType;
  bit<16> protoType;
  bit<8>  hwAddrLen;
  bit<8>  protoAddrLen;
  bit<16> opcode;
  bit<48> srcMac;
  bit<32> srcIP;
  bit<48> dstMac;
  bit<32> dstIP;
}

struct headers_t {
  ethernet_t ethernet;
  arp_t      arp;
}

struct metadata_t { }

parser parse(packet_in pkt, out headers_t hdr,
             inout metadata_t meta, inout standard_metadata_t std) {

  state start {
    transition parse_ethernet;
  }

  state parse_ethernet {
    pkt.extract(hdr.ethernet);
    transition select(hdr.ethernet.etherType) {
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

  action drop() {
    mark_to_drop(std);
  }

  action forward(bit<9> port) {
    std.egress_spec = port;
  }

  table dmac {
    key = { hdr.ethernet.dstAddr: exact; }
    actions = { forward; drop; }
    default_action = drop();
  }

  // Rewrite the ARP request currently in hdr into an ARP reply claiming
  // target_mac as the owner of the requested IP, and send it back out
  // the port the request arrived on.
  action send_arp_reply(bit<48> target_mac) {
    bit<48> requester_mac = hdr.arp.srcMac;
    bit<32> requester_ip  = hdr.arp.srcIP;
    bit<32> target_ip     = hdr.arp.dstIP;

    hdr.arp.opcode = ARP_REPLY;
    hdr.arp.srcMac = target_mac;
    hdr.arp.srcIP  = target_ip;
    hdr.arp.dstMac = requester_mac;
    hdr.arp.dstIP  = requester_ip;

    hdr.ethernet.dstAddr = requester_mac;
    hdr.ethernet.srcAddr = target_mac;

    std.egress_spec = std.ingress_port;
  }

  table arp_table {
    key = { hdr.arp.dstIP: exact; }
    actions = { send_arp_reply; drop; }
    default_action = drop();
  }

  apply {
    if (hdr.arp.isValid() && hdr.arp.opcode == ARP_REQUEST) {
      arp_table.apply();
    } else {
      dmac.apply();
    }
  }
}

control egress(inout headers_t hdr,
               inout metadata_t meta, inout standard_metadata_t std) {
  apply { }
}

control deparse(packet_out pkt, in headers_t hdr) {
  apply {
    pkt.emit(hdr.ethernet);
    pkt.emit(hdr.arp);
  }
}

control no_checksum(inout headers_t hdr, inout metadata_t meta) { apply {  } }

V1Switch(parse(),no_checksum(),ingress(),egress(),no_checksum(),deparse()) main;
