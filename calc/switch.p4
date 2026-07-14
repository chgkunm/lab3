#include <core.p4>
#include <v1model.p4>

const bit<16> TYPE_CALC = 0x1234;

header ethernet_t {
  bit<48> dstAddr;
  bit<48> srcAddr;
  bit<16> etherType;
}

header calc_t {
  bit<8> op;
  int<32> a;
  int<32> b;
}

struct headers_t {
  ethernet_t eth;
  calc_t calc;
}

struct metadata_t { }

parser parse(packet_in pkt, out headers_t hdr,
             inout metadata_t meta, inout standard_metadata_t std) {
              
  state start {
    pkt.extract(hdr.eth);
    transition select(hdr.eth.etherType) {
      TYPE_CALC: parse_calc;
      default: accept;
    }
  }

  state parse_calc {
    pkt.extract(hdr.calc);
    transition accept;
  }
}

#define SIGNED(bits,var) ((int<bits>)(bit<bits>)var)

control calculator(inout headers_t hdr, inout metadata_t meta,
                   inout standard_metadata_t std) {

  register<int<32>>(1) mem;

  action add() {
    hdr.calc.a = hdr.calc.a + hdr.calc.b;
  }

  action minv() {
    if (SIGNED(32, hdr.calc.a) > SIGNED(32, hdr.calc.b)) {
      hdr.calc.a = hdr.calc.b;
    }
  }

  action maxv() {
    if (SIGNED(32, hdr.calc.a) < SIGNED(32, hdr.calc.b)) {
      hdr.calc.a = hdr.calc.b;
    }
  }

  action neg() {
    hdr.calc.a = -hdr.calc.a;
  }

  action shl() {
    hdr.calc.a = hdr.calc.a << 1;
  }

  action shr() {
    hdr.calc.a = hdr.calc.a >> 1;
  }

  action mstore() {
    int<32> old;
    mem.read(old, 0);
    mem.write(0, hdr.calc.a);
    hdr.calc.a = old;
  }

  action mload() {
    int<32> old;
    mem.read(old, 0);
    hdr.calc.a = old;
  }

  action madd() {
    int<32> old;
    mem.read(old, 0);
    mem.write(0, old + hdr.calc.a);
    hdr.calc.a = old;
  }

  action mmin() {
    int<32> old;
    int<32> next;
    mem.read(old, 0);

    next = old;
    if (SIGNED(32, hdr.calc.a) < SIGNED(32, old)) {
      next = hdr.calc.a;
    }

    mem.write(0, next);
    hdr.calc.a = old;
  }

  action mmax() {
    int<32> old;
    int<32> next;
    mem.read(old, 0);

    next = old;
    if (SIGNED(32, hdr.calc.a) > SIGNED(32, old)) {
      next = hdr.calc.a;
    }

    mem.write(0, next);
    hdr.calc.a = old;
  }

  action mneg() {
    int<32> old;
    mem.read(old, 0);
    mem.write(0, -old);
    hdr.calc.a = old;
  }

  action mshl() {
    int<32> old;
    mem.read(old, 0);
    mem.write(0, old << 1);
    hdr.calc.a = old;
  }

  action mshr() {
    int<32> old;
    mem.read(old, 0);
    mem.write(0, SIGNED(32, old) >> 1);
    hdr.calc.a = old;
  }

  action send_back() {
    bit<48> tmp;

    tmp = hdr.eth.srcAddr;
    hdr.eth.srcAddr = hdr.eth.dstAddr;
    hdr.eth.dstAddr = tmp;

    std.egress_spec = std.ingress_port;
  }

  table calc_tbl {
    key = {
      hdr.calc.op: exact;
    }

    actions = {
      add;
      minv;
      maxv;
      neg;
      shl;
      shr;
      mstore;
      mload;
      madd;
      mmin;
      mmax;
      mneg;
      mshl;
      mshr;
      NoAction;
    }

    const entries = {
      1  : add();
      2  : minv();
      3  : maxv();
      4  : neg();
      5  : shl();
      6  : shr();

      11 : mstore();
      12 : mload();
      13 : madd();
      14 : mmin();
      15 : mmax();
      16 : mneg();
      17 : mshl();
      18 : mshr();
    }

    default_action = NoAction();
  }

  apply {
    calc_tbl.apply();
    send_back();
  }
}

control ingress(inout headers_t hdr, inout metadata_t meta,
                inout standard_metadata_t std) {
    calculator() calc;

    // Plain L2 forwarding for anything that isn't a calculator packet,
    // so the switch still behaves as a normal switch for other traffic
    // (e.g. ARP, ICMP between hosts).
    register<bit<16>>(1) flood_mgid;

    action drop() { mark_to_drop(std); }
    action flood() { flood_mgid.read(std.mcast_grp, 0); }
    action forward(bit<9> port) { std.egress_spec = port; }

    table dmac {
        key            = { hdr.eth.dstAddr : exact; }
        actions        = { forward; flood; drop; }
        size           = 4096;
        default_action = flood();
    }

    apply {
        if (hdr.calc.isValid()) {
            calc.apply(hdr, meta, std);
        } else {
            dmac.apply();
        }
    }
}

control egress(inout headers_t hdr, inout metadata_t meta,
               inout standard_metadata_t std) {
  const bit<32> PKT_INSTANCE_TYPE_REPLICATION = 5;

  apply {
    // Drop the flooded copy that would loop back out the ingress port
    // (same trick as the l2 reference switch).
    if (std.instance_type == PKT_INSTANCE_TYPE_REPLICATION &&
        std.egress_port == std.ingress_port) {
      mark_to_drop(std);
    }
  }
}

control deparse(packet_out pkt, in headers_t hdr) {
  apply {
    pkt.emit(hdr.eth);    
    pkt.emit(hdr.calc);
  }
}

control no_checksum(inout headers_t hdr, inout metadata_t meta) { apply {  } }

V1Switch(parse(),no_checksum(),ingress(),egress(),no_checksum(),deparse()) main;
