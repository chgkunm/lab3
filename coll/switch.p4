#include <core.p4>
#include <v1model.p4>

// ===========================================================================
// In-network AllReduce (streaming aggregation), SwitchML-style.
//
// Protocol (custom L5 header directly over UDP, dst UDP port = COLL_PORT):
//
//   ptype    (8b)  1 = DATA (worker -> switch), 2 = RESULT (switch -> workers)
//   op       (8b)  reduction op. Only SUM (0) is implemented in the dataplane.
//   rank     (8b)  sender's rank (only meaningful for DATA)
//   world    (8b)  number of workers N taking part in this AllReduce
//   chunk_id (32b) globally increasing chunk sequence number. Workers keep a
//                  running counter across ALL AllReduce calls they make (it
//                  never resets), so every chunk of every call gets a unique,
//                  monotonically increasing id understood identically by
//                  every rank (they call AllReduce in lockstep).
//   count    (16b) number of meaningful values in this chunk (<= MAX_VALUES,
//                  the last chunk of a vector is usually a partial one)
//   _pad     (16b) reserved / alignment
//   val0..7  (32b each) up to MAX_VALUES=8 signed 32-bit values. Workers
//                  zero-pad unused lanes so plain SUM stays correct.
//
// Each worker sends a DATA packet per chunk to the broadcast address on
// COLL_PORT (the switch is the only thing that ever looks at UDP dst port
// COLL_PORT -- see note below on why the L3/L4 destination doesn't matter).
// The switch keeps NUM_SLOTS logical aggregation slots, each with 2 physical
// versions (double buffering, as described in the assignment): the slot for
// a chunk is `chunk_id % NUM_SLOTS`, and which of its two versions is used
// alternates every NUM_SLOTS chunks -- i.e. physical slot index is:
//
//     idx = (chunk_id % NUM_SLOTS) * 2 + ((chunk_id / NUM_SLOTS) % 2)
//
// A physical slot remembers which chunk_id it currently holds (its "tag"),
// how many *distinct* ranks have contributed so far, a per-rank bitmap (to
// make retransmissions idempotent -- a worker resending the same DATA packet
// must not be counted twice), and the running per-lane sums.
//
// When the N-th distinct contribution for a slot arrives, the switch turns
// that same packet into a RESULT packet (rewriting ptype + the value lanes)
// and broadcasts it to every worker port (multicast group), INCLUDING the
// ingress port -- unlike a normal L2 flood, the sender also needs a copy.
//
// If a worker's own copy of the RESULT gets lost, it simply resends its
// DATA packet for that chunk_id. Because that slot is still tagged with the
// same chunk_id (double buffering keeps it around until 2 more chunks have
// gone through that logical slot) and the rank's bit is already set in the
// bitmap, the switch does NOT re-add the contribution -- it just rebuilds
// and re-broadcasts the (already complete) RESULT. This is what makes the
// scheme resilient to loss in both directions without any extra message
// types.
//
// Non-collective traffic (anything that isn't a DATA packet on COLL_PORT)
// is handled with plain L2 dst-mac forwarding + flooding, same as the l2/arp
// reference switches, so the switch keeps working normally otherwise.
// ===========================================================================

const bit<16> TYPE_IPV4   = 0x0800;
const bit<8>  PROTO_UDP   = 17;
const bit<16> COLL_PORT   = 5555;

const bit<8> COLL_DATA   = 1;
const bit<8> COLL_RESULT = 2;

const bit<32> PKT_INSTANCE_TYPE_REPLICATION = 5;

header ethernet_t {
  bit<48> dstAddr;
  bit<48> srcAddr;
  bit<16> etherType;
}

header ipv4_t {
  bit<4>  version;
  bit<4>  ihl;
  bit<8>  diffserv;
  bit<16> totalLen;
  bit<16> identification;
  bit<3>  flags;
  bit<13> fragOffset;
  bit<8>  ttl;
  bit<8>  protocol;
  bit<16> hdrChecksum;
  bit<32> srcAddr;
  bit<32> dstAddr;
}

header udp_t {
  bit<16> srcPort;
  bit<16> dstPort;
  bit<16> length_;
  bit<16> checksum;
}

// MAX_VALUES must match MAX_VALUES in worker.py
header coll_t {
  bit<8>  ptype;
  bit<8>  op;
  bit<8>  rank;
  bit<8>  world;
  bit<32> chunk_id;
  bit<16> count;
  bit<16> _pad;
  bit<32> val0;
  bit<32> val1;
  bit<32> val2;
  bit<32> val3;
  bit<32> val4;
  bit<32> val5;
  bit<32> val6;
  bit<32> val7;
}

struct headers_t {
  ethernet_t eth;
  ipv4_t     ipv4;
  udp_t      udp;
  coll_t     coll;
}

struct metadata_t {
  bool is_coll_result;
}

parser parse(packet_in pkt, out headers_t hdr,
             inout metadata_t meta, inout standard_metadata_t std) {

  state start {
    transition parse_ethernet;
  }

  state parse_ethernet {
    pkt.extract(hdr.eth);
    transition select(hdr.eth.etherType) {
      TYPE_IPV4: parse_ipv4;
      default:   accept;
    }
  }

  state parse_ipv4 {
    pkt.extract(hdr.ipv4);
    transition select(hdr.ipv4.protocol) {
      PROTO_UDP: parse_udp;
      default:   accept;
    }
  }

  state parse_udp {
    pkt.extract(hdr.udp);
    transition select(hdr.udp.dstPort) {
      COLL_PORT: parse_coll;
      default:   accept;
    }
  }

  state parse_coll {
    pkt.extract(hdr.coll);
    transition accept;
  }
}

// ---------------------------------------------------------------------------
// Streaming aggregation. NUM_SLOTS logical slots x 2 (double buffer) = 8
// physical slots. NUM_SLOTS must be a power of two (we use masks, not %).
// ---------------------------------------------------------------------------
control coll_agg(inout headers_t hdr, inout metadata_t meta,
                  inout standard_metadata_t std) {

  register<bit<16>>(1) coll_mgid; // multicast group used to broadcast RESULTs

  // one entry per physical slot (8 = NUM_SLOTS(4) * 2)
  register<bit<32>>(8) reg_tag;      // 0 = never used; else (chunk_id+1) held here
  register<bit<32>>(8) reg_ncontrib; // # distinct ranks that contributed so far
  register<bit<32>>(8) reg_bitmap;   // bit i set => rank i already contributed
  register<bit<16>>(8) reg_count;    // `count` field of the chunk held here

  register<bit<32>>(8) reg_v0;
  register<bit<32>>(8) reg_v1;
  register<bit<32>>(8) reg_v2;
  register<bit<32>>(8) reg_v3;
  register<bit<32>>(8) reg_v4;
  register<bit<32>>(8) reg_v5;
  register<bit<32>>(8) reg_v6;
  register<bit<32>>(8) reg_v7;

  action drop() { mark_to_drop(std); }

  action process() {
    bit<32> idx;
    bit<32> want_tag;
    bit<32> cur_tag;
    bit<32> ncontrib;
    bit<32> bitmap;
    bit<32> rank_bit;
    bit<16> stored_count;
    bit<16> grp;

    bit<32> v0; bit<32> v1; bit<32> v2; bit<32> v3;
    bit<32> v4; bit<32> v5; bit<32> v6; bit<32> v7;

    // idx = (chunk_id & 3) * 2 + ((chunk_id >> 2) & 1)   -- NUM_SLOTS = 4
    idx = (hdr.coll.chunk_id & 32w0x3) * 2 + ((hdr.coll.chunk_id >> 2) & 32w0x1);
    want_tag = hdr.coll.chunk_id + 1;
    rank_bit = 32w1 << (bit<32>)hdr.coll.rank;

    reg_tag.read(cur_tag, idx);

    if (cur_tag != want_tag) {
      // Fresh generation for this physical slot (first ever use, or the
      // slot was previously holding an older, now-retired chunk_id):
      // (re)initialize the accumulator with just this contribution.
      reg_tag.write(idx, want_tag);
      reg_ncontrib.write(idx, 32w1);
      reg_bitmap.write(idx, rank_bit);
      reg_count.write(idx, hdr.coll.count);

      reg_v0.write(idx, hdr.coll.val0);
      reg_v1.write(idx, hdr.coll.val1);
      reg_v2.write(idx, hdr.coll.val2);
      reg_v3.write(idx, hdr.coll.val3);
      reg_v4.write(idx, hdr.coll.val4);
      reg_v5.write(idx, hdr.coll.val5);
      reg_v6.write(idx, hdr.coll.val6);
      reg_v7.write(idx, hdr.coll.val7);

      ncontrib     = 32w1;
      stored_count = hdr.coll.count;
      v0 = hdr.coll.val0; v1 = hdr.coll.val1; v2 = hdr.coll.val2; v3 = hdr.coll.val3;
      v4 = hdr.coll.val4; v5 = hdr.coll.val5; v6 = hdr.coll.val6; v7 = hdr.coll.val7;
    } else {
      reg_bitmap.read(bitmap, idx);
      if ((bitmap & rank_bit) == 32w0) {
        // Brand new contribution towards the current generation.
        reg_v0.read(v0, idx); v0 = v0 + hdr.coll.val0; reg_v0.write(idx, v0);
        reg_v1.read(v1, idx); v1 = v1 + hdr.coll.val1; reg_v1.write(idx, v1);
        reg_v2.read(v2, idx); v2 = v2 + hdr.coll.val2; reg_v2.write(idx, v2);
        reg_v3.read(v3, idx); v3 = v3 + hdr.coll.val3; reg_v3.write(idx, v3);
        reg_v4.read(v4, idx); v4 = v4 + hdr.coll.val4; reg_v4.write(idx, v4);
        reg_v5.read(v5, idx); v5 = v5 + hdr.coll.val5; reg_v5.write(idx, v5);
        reg_v6.read(v6, idx); v6 = v6 + hdr.coll.val6; reg_v6.write(idx, v6);
        reg_v7.read(v7, idx); v7 = v7 + hdr.coll.val7; reg_v7.write(idx, v7);

        reg_ncontrib.read(ncontrib, idx);
        ncontrib = ncontrib + 32w1;
        reg_ncontrib.write(idx, ncontrib);
        reg_bitmap.write(idx, bitmap | rank_bit);
      } else {
        // Duplicate / retransmit of a contribution we already counted:
        // do NOT add it again, just recover the current accumulator state
        // so we can (re)send the result below if it is already complete.
        reg_v0.read(v0, idx); reg_v1.read(v1, idx); reg_v2.read(v2, idx); reg_v3.read(v3, idx);
        reg_v4.read(v4, idx); reg_v5.read(v5, idx); reg_v6.read(v6, idx); reg_v7.read(v7, idx);
        reg_ncontrib.read(ncontrib, idx);
      }
      reg_count.read(stored_count, idx);
    }

    if (ncontrib >= (bit<32>)hdr.coll.world) {
      // Generation complete (either just now, or a straggler is asking
      // again because its earlier copy of the RESULT was lost): (re)send.
      hdr.coll.ptype = COLL_RESULT;
      hdr.coll.count = stored_count;
      hdr.coll.val0 = v0; hdr.coll.val1 = v1; hdr.coll.val2 = v2; hdr.coll.val3 = v3;
      hdr.coll.val4 = v4; hdr.coll.val5 = v5; hdr.coll.val6 = v6; hdr.coll.val7 = v7;

      // We rewrote the UDP payload in-network without recomputing the UDP
      // checksum -- mark it "no checksum" (valid for IPv4) so the kernel on
      // the receiving hosts doesn't drop it.
      hdr.udp.checksum = 16w0;

      meta.is_coll_result = true;
      coll_mgid.read(grp, 0);
      std.mcast_grp = grp;
    } else {
      drop();
    }
  }

  apply {
    process();
  }
}

control ingress(inout headers_t hdr, inout metadata_t meta,
                 inout standard_metadata_t std) {

  coll_agg() coll;

  register<bit<16>>(1) flood_mgid;

  action drop()               { mark_to_drop(std); }
  action flood()               { flood_mgid.read(std.mcast_grp, 0); }
  action forward(bit<9> port)  { std.egress_spec = port; }

  table dmac {
    key            = { hdr.eth.dstAddr: exact; }
    actions        = { forward; flood; drop; }
    size           = 4096;
    default_action = flood();
  }

  apply {
    meta.is_coll_result = false;

    if (hdr.coll.isValid() && hdr.coll.ptype == COLL_DATA) {
      coll.apply(hdr, meta, std);
    } else {
      dmac.apply();
    }
  }
}

control egress(inout headers_t hdr, inout metadata_t meta,
                inout standard_metadata_t std) {
  apply {
    // Filter the replicated copy that would loop back out the ingress port
    // -- but NOT for a coll RESULT broadcast, where the original sender
    // also needs its copy (unlike a plain L2 flood).
    if (std.instance_type == PKT_INSTANCE_TYPE_REPLICATION &&
        std.egress_port == std.ingress_port &&
        !meta.is_coll_result) {
      mark_to_drop(std);
    }
  }
}

control deparse(packet_out pkt, in headers_t hdr) {
  apply {
    pkt.emit(hdr.eth);
    pkt.emit(hdr.ipv4);
    pkt.emit(hdr.udp);
    pkt.emit(hdr.coll);
  }
}

control no_checksum(inout headers_t hdr, inout metadata_t meta) { apply {  } }

V1Switch(parse(), no_checksum(), ingress(), egress(), no_checksum(), deparse()) main;
