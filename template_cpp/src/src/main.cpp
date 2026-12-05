// ================ MILESTONE 2: FIFO-ORDER UNIFORM RELIABLE BROADCAST ================
//
// Every process broadcasts messages 1..m and delivers the messages of every process (itself included), with:
//   FRB1-FRB4 = uniform reliable broadcast (URB), FRB5 = FIFO order per sender (project description, Interface 2).
//
// Book = C. Cachin, R. Guerraoui, L. Rodrigues, "Introduction to Reliable and Secure Distributed Programming",
//        2nd ed., Springer, 2011 (the course textbook).
//
// The stack, bottom to top:
//   1. Perfect links: stubborn retransmission + duplicate elimination (Book §2.4.3 Algorithm 2.1 "Retransmit Forever",
//      §2.4.4 Algorithm 2.2 "Eliminate Duplicates"; our Milestone 1 code), with a sliding window, batching of 8
//      messages per packet and cumulative + bitmap ACKs (RFC 9293 §3.4, RFC 4585 §6.2.1, RFC 2018).
//   2. URB without a failure detector: Book §3.4.3 Algorithm 3.5 "Majority-Ack Uniform Reliable Broadcast" (p. 84),
//      i.e. Algorithm 3.4 "All-Ack URB" (§3.4.2) with candeliver(m) = #(ack[m]) > N/2. Also course exercise session
//      1-2, Exercise 4, and project FAQ Q10. It needs a majority of correct processes (N > 2f), which the project
//      guarantees (at most a minority crashes).
//   3. FIFO order: Book §3.9.3 Algorithm 3.12 "Broadcast with Sequence Number" (p. 101): deliver the messages of
//      each sender s in sequence-number order, with one counter next[s] per sender (here: Origin::deliverNext).
//      The book notes the uniform variant is obtained by running it over URB instead of regular reliable broadcast.
//
// How Algorithm 3.5 maps onto this code:
//   - A stream is (origin s, peer d): all messages of origin s that I send to d. Each stream is one perfect link
//     with its own window and ACKs (struct Stream). "bebBroadcast m" = send m on my streams to every peer.
//   - "ack[m]" = Origin::acks[seq % W]: bit p is set once I received m from p (bit "me": I have m).
//   - "candeliver(m)" = I have m and (more than N/2 bits are set, or m is below the origin's "stable" mark, below).
//   - FIFO: only Origin::deliverNext may be delivered.
//
// Why not relay every message to everyone right away (as Algorithm 3.5 does)? It costs N*(N-1) transmissions per
// broadcast; measured: at N = 50 and N = 128 almost nothing gets delivered. So the "who has m" information is
// collected by the origin instead, and relaying only starts when something looks stuck:
//   - Every receiver ACKs the origin (cumulative ACK "I have every seq < low"). The origin computes
//     stable = the majority-th largest "low" (itself included): a majority has every seq < stable. That is exactly
//     the quorum of Algorithm 3.5, with the acks counted at the origin. It sends `stable` in every DATA header.
//     Ref (majority-th largest value): https://en.cppreference.com/w/cpp/algorithm/nth_element
//   - allDone = the smallest "low"/"stable" that every peer reported back: everybody has every seq < allDone and
//     knows it is stable (idea of Book §3.9.6 Algorithm 3.14 "Garbage-Collection of Causal Past", p. 106, and
//     Lecture 3 Algorithm 1' (gc): once everyone has a message, nobody needs to send it again).
//   - Lazy relay (Book §3.3.2 Algorithm 3.2 "Lazy Reliable Broadcast", p. 78): a non-origin relays origin s's
//     messages only when it suspects s crashed: nothing heard from s for kRelayAfter, while it holds messages
//     that not everyone has (>= allDone_s). A live origin retransmits to slow peers itself, so relays are only
//     needed when it crashed. The book relays when a perfect failure detector reports the crash; we cannot build
//     one (FAQ Q10), so we suspect on silence, as Book §2.6.2 Algorithm 2.5 "Exclude on Timeout" (p. 51) does
//     under synchrony. A wrong suspicion (slow origin) only costs extra traffic (course exercise session 1-2,
//     Exercise 3: violated accuracy wastes resources): every delivery still needs a majority (copies counted as in
//     Algorithm 3.5, or the origin's stable mark). Like the eventually perfect failure detector of Book §2.6.4
//     Algorithm 2.7 "Increasing Timeout" (p. 55), each false suspicion (we hear from the origin again while
//     relaying for it) adds kRelayAfter to that origin's timeout, so false suspicions die out on a slow machine.
//     Measured (P = 128 on 2 cores, 30 s): triggering on "allDone stalled" made every process relay whenever any
//     process was slow (23k deliveries/s); silence with a 1 s base timeout still gave ~8600 false suspicions
//     (~110k/s); 3 s gives ~60 (740k/s; with relaying disabled entirely: ~800k/s).
//   Uniform agreement, sketch (Book §3.4.3 "Correctness"): a delivered m is held by a majority, hence by a correct
//   process. If the origin is correct it retransmits m and `stable` to everyone until they ACK. If it crashed,
//   it goes silent, every correct holder starts relaying, every correct process gets m and relays it, and
//   each sees copies from all correct processes, a majority, so it delivers.
//
// Payloads (FAQ Q5): a process regenerates the payload of its own messages from the seq number.
// For messages relayed on behalf of another origin there are two variants, chosen at compile time
// (RELAY_STORES_PAYLOADS) until the course answers whether Q5 also covers relays:
//   _YES (0, default): the relayer also regenerates the payload from the seq number.
//   _NO  (1):          the relayer stores the payload bytes it received, until every peer has acked them.
// The wire format is payload-agnostic in both: every message carries its length and its bytes.
//
// 1. Packets (all multi-byte integers in network byte order, written with put4/get4/put2/get2):
//
// 1.1 DATA: up to 8 messages of ONE origin to one peer (k = 0: header only, carries stable/allDone).
//      0        1        2        3        4-7            8-11            then k messages:
//    +--------+--------+--------+-----+--------------+---------------+   +----------+----------+---------------+
//    | type=1 | sender | origin |  k  | stable (4B)  | allDone (4B)  |   | seq (4B) | len (2B) | payload (len) |
//    +--------+--------+--------+-----+--------------+---------------+   +----------+----------+---------------+
//
// 1.2 ACK: the receiver d tells sender p which messages of origin s it got FROM p (complete state, like M1),
//          d's window start for s, and the stable/allDone marks d knows for s (so p knows when d needs a
//          header-only update).
//      0        1        2        3-6         7-10        11-14         15-18           then W/32 words:
//    +--------+--------+--------+----------+-----------+-------------+---------------+   +--------------------+
//    | type=2 | sender | origin | low (4B) | next (4B) | stable (4B) | allDone (4B)  |   | mask word (4B=32b) | x W/32
//    +--------+--------+--------+----------+-----------+-------------+---------------+   +--------------------+
//    - low:  every seq < low of origin s was received from p, or is already delivered (so p can stop sending it).
//    - next: d's deliverNext for s: d accepts only seq < next + W, so p never sends beyond (flow control).
//    - mask: bit i <=> "I also got seq low+1+i from p" (out-of-order arrivals, as in Milestone 1).
//
// 2. Memory does not depend on m (FAQ Q34): per origin a window of W ack-sets, per (origin, peer) one Stream.
//    A receiver accepts origin s's messages only in [deliverNext_s, deliverNext_s + W); anything beyond is dropped
//    and retransmitted later by the stubborn link. (Variant _NO also keeps the payloads not yet acked by every peer.)

#include <arpa/inet.h>
#include <algorithm>
#include <atomic>
#include <bitset>
#include <chrono>
#include <cstring>
#include <deque>
#include <fstream>
#include <functional>
#include <netinet/in.h>
#include <poll.h>
#include <signal.h>
#include <string>
#include <sys/socket.h>
#include <sys/uio.h>
#include <thread>
#include <vector>

#include "logger.hpp"
#include "parser.hpp"

#ifndef RELAY_STORES_PAYLOADS
#define RELAY_STORES_PAYLOADS 0 // 0 = variant _YES (regenerate relayed payloads), 1 = variant _NO (store them)
#endif

namespace {

constexpr bool kStorePayloads = RELAY_STORES_PAYLOADS != 0;

constexpr uint8_t kData = 1, kAck = 2;
constexpr unsigned kMaxBatch = 8;          // project rule: at most 8 messages per packet
constexpr size_t kMaxProcs = 128;          // project limit on the number of processes
constexpr uint32_t kMaxWindow = 256, kMinWindow = 32;
uint32_t W = kMinWindow;                   // per-origin window, set in main() by windowFor()

// Fixed retransmission timeout (as in M1), how often the retransmission scan runs (also the poll timeout),
// and how long an origin may stay silent before non-origins suspect it and start relaying (lazy relay).
constexpr auto kRTO = std::chrono::milliseconds(500);
// Exponential backoff: each expiry doubles a stream's timeout, up to kMaxRTO; any ACK progress resets it
// (RFC 6298 §5.5, https://www.rfc-editor.org/rfc/rfc6298#section-5). Without it, under netem (RTT ~400-500 ms,
// 10% loss) streams resent whole windows every 500 ms and saturated the network.
constexpr auto kMaxRTO = std::chrono::milliseconds(8000);
constexpr auto kScanEvery = std::chrono::milliseconds(50);
constexpr auto kRelayAfter = std::chrono::milliseconds(3000);
// An origin never stays silent this long toward a peer that may still hold messages not everyone has
// (header-only keepalive), so the peer doesn't suspect it while it is alive but has nothing new for it
// (heartbeats, as in Book §2.6.2 Algorithm 2.5). Half the suspicion timeout. Once the peer knows that all
// my messages are everywhere (its allDone = my next seq) it cannot suspect me, so keepalives stop.
constexpr auto kKeepalive = std::chrono::milliseconds(1500);

constexpr unsigned kBurst = 64;            // packets per recvmmsg / ACKs per sendmmsg
constexpr size_t kSlot = 1500;             // receive buffer per packet (our DATA packets are at most 92 B)
constexpr size_t kDataHeader = 12;
constexpr size_t kAckHeader = 19;
constexpr size_t kMaxAck = kAckHeader + 4 * (kMaxWindow / 32);

// Ref: https://en.cppreference.com/cpp/chrono/steady_clock ("steady_clock [...] is most suitable for measuring intervals.")
using Clock = std::chrono::steady_clock;

// Set by main on SIGTERM/SIGINT; the worker checks it before every send and after every receive.
std::atomic<bool> stopFlag{false};

void put4(uint8_t *p, uint32_t v) {
  v = htonl(v);
  std::memcpy(p, &v, 4);
}
uint32_t get4(const uint8_t *p) {
  uint32_t v;
  std::memcpy(&v, p, 4);
  return ntohl(v);
}
void put2(uint8_t *p, uint16_t v) {
  v = htons(v);
  std::memcpy(p, &v, 2);
}
uint16_t get2(const uint8_t *p) {
  uint16_t v;
  std::memcpy(&v, p, 2);
  return ntohs(v);
}

size_t ackSize() { return kAckHeader + 4 * size_t{W / 32}; }

// Same idea as M1: a fixed budget of in-flight messages per receiver, split over the n-1 origins sending to it.
// shortcut: budget 3200 comes from M1 tuning; retune for M2 in Phase 4.
uint32_t windowFor(size_t nProcesses) {
  constexpr size_t kBudget = 3200;
  size_t senders = nProcesses < 2 ? 1 : nProcesses - 1;
  size_t w = (kBudget / senders) / 32 * 32; // multiple of 32: the ACK mask is sent in 32-bit words
  return static_cast<uint32_t>(std::clamp<size_t>(w, kMinWindow, kMaxWindow));
}

bool waitReadable(int sock, int timeoutMs) {
  pollfd p{sock, POLLIN, 0};
  return poll(&p, 1, timeoutMs) > 0 && (p.revents & POLLIN);
}

// Per-origin state of Algorithm 3.5 + Algorithm 3.12.
struct Origin {
  uint32_t deliverNext = 1;                     // next[s] of Algorithm 3.12: all seq < it are delivered
  std::vector<std::bitset<kMaxProcs + 1>> acks; // ack[m] of Algorithm 3.5, for seq in [deliverNext, deliverNext+W)
  uint32_t stable = 1;                          // a majority has every seq < stable (computed by the origin)
  uint32_t allDone = 1;                         // every process has every seq < allDone and knows it is stable
  Clock::time_point lastHeard;                  // last packet from the origin itself (lazy-relay suspicion timer)
  Clock::duration suspectAfter = kRelayAfter;   // silence before suspecting it (grows on false suspicions)
  bool relay = false;                           // lazy relay active for this origin (never for myself)
  std::deque<std::string> payloads;             // variant _NO only: payloads[seq - payloadBase]
  uint32_t payloadBase = 1;
};

// One perfect link: the messages of one origin that I send to one peer (Book §2.4.3-2.4.4, M1 sliding window).
struct Stream {
  uint32_t ackLow = 1;            // the peer acked every seq < ackLow
  uint32_t sentHigh = 1;          // every seq < sentHigh was sent at least once; [ackLow, sentHigh) is in flight
  uint32_t peerNext = 1;          // the peer's deliverNext: it accepts only seq < peerNext + W
  uint32_t peerStable = 1;        // stable mark the peer reported back in its ACKs
  uint32_t peerAllDone = 1;       // allDone mark the peer reported back in its ACKs
  uint32_t sentStable = 1;        // last stable mark I sent on this stream
  std::bitset<kMaxWindow> acked;  // acked out of order, for seq in [ackLow, ackLow + W), index seq % W
  Clock::time_point lastProgress; // one retransmission timer per stream (as TCP, RFC 6298 §5)
  Clock::time_point lastSent;     // last packet sent on this stream (keepalive)
  Clock::duration rto = kRTO;     // current retransmission timeout (doubles on expiry, see kMaxRTO)
};

class Node {
public:
  Node(int sock, const std::vector<sockaddr_in> &addrs, const std::vector<size_t> &ids, size_t me, uint32_t m,
       Logger &log)
      : sock_(sock), addrs_(addrs), ids_(ids), me_(me), m_(m), n_(ids.size()), stride_(addrs.size()), log_(log),
        origins_(addrs.size()), streams_(addrs.size() * addrs.size()), dirtyFlag_(addrs.size(), 0),
        touchedFlag_(addrs.size(), 0), ackFlag_(addrs.size() * addrs.size(), 0) {
    auto start = Clock::now();
    for (size_t id : ids_) {
      origins_[id].acks.resize(W);
      origins_[id].lastHeard = start;
      if (id != me_) peers_.push_back(id);
    }
  }

  void run() {
    auto lastScan = Clock::now();
    while (!stopFlag) {
      auto now = Clock::now();
      broadcastNew();
      pushDirty(now);
      if (now - lastScan >= kScanEvery) {
        lastScan = now;
        scan(now);
      }
      if (waitReadable(sock_, static_cast<int>(kScanEvery.count()))) {
        receiveBurst(Clock::now());
      } else {
        drained_ = true;
      }
    }
  }

private:
  Stream &stream(size_t s, size_t d) { return streams_[s * stride_ + d]; }

  bool knownPeer(size_t id) const { return id != 0 && id < stride_ && id != me_ && addrs_[id].sin_port != 0; }
  bool knownOrigin(size_t id) const { return id != 0 && id < stride_ && addrs_[id].sin_port != 0; }

  void markDirty(size_t s) {
    if (!dirtyFlag_[s]) {
      dirtyFlag_[s] = 1;
      dirty_.push_back(s);
    }
  }

  void touched(size_t s) {
    if (!touchedFlag_[s]) {
      touchedFlag_[s] = 1;
      touched_.push_back(s);
    }
  }

  // "I have m": delivered already, or received/broadcast and still in the window.
  bool has(size_t s, uint32_t seq) const {
    const Origin &o = origins_[s];
    if (seq < o.deliverNext) return true;
    if (seq - o.deliverNext >= W) return false;
    return o.acks[seq % W][me_];
  }

  // Do I send origin s's messages at all? Always for my own; for others only in lazy-relay mode.
  bool sending(size_t s) const { return s == me_ || origins_[s].relay; }

  // Broadcast new messages while my own window has room: my messages must be stable (held by a majority) and
  // delivered before the window slides, which bounds memory everywhere. "b" is logged before the first send (M1).
  void broadcastNew() {
    Origin &o = origins_[me_];
    bool any = false;
    while (myNext_ <= m_ && myNext_ - o.deliverNext < W) {
      log_.broadcast(myNext_);
      o.acks[myNext_ % W][me_] = true; // beb also delivers to myself (Algorithm 3.4: ack[m] includes self)
      myNext_++;
      any = true;
    }
    if (any) {
      markDirty(me_);
      if (peers_.empty()) updateMyMarks(); // alone: my own "have" is already a majority
    }
  }

  // Payload of (s, seq) into out (room bytes free); returns its length, or -1 if unavailable or too big
  // (neither happens for the messages we send: we only send what we have, and payloads are 4 B).
  int payload(size_t s, uint32_t seq, uint8_t *out, size_t room) const {
    if (!kStorePayloads || s == me_) { // FAQ Q5: regenerate from the seq number (_YES; own messages in both variants)
      if (room < 4) return -1;
      put4(out, seq);
      return 4;
    }
    const Origin &o = origins_[s]; // _NO: the bytes received from the network
    if (seq < o.payloadBase || seq - o.payloadBase >= o.payloads.size()) return -1;
    const std::string &p = o.payloads[seq - o.payloadBase];
    if (p.size() > room) return -1;
    std::memcpy(out, p.data(), p.size());
    return static_cast<int>(p.size());
  }

  void storePayload(size_t s, uint32_t seq, const uint8_t *p, size_t len) {
    if (!kStorePayloads || s == me_) return;
    Origin &o = origins_[s];
    if (seq < std::max(o.payloadBase, o.allDone)) return; // everyone has it: nobody will ask me for it
    if (o.payloads.empty()) o.payloadBase = std::max(o.payloadBase, o.allDone);
    size_t idx = seq - o.payloadBase;
    if (idx >= o.payloads.size()) o.payloads.resize(idx + 1);
    o.payloads[idx].assign(reinterpret_cast<const char *>(p), len);
  }

  // _NO: drop the payloads everyone has (below allDone; Book §3.9.6 Algorithm 3.14 idea). Relays never send
  // anything below allDone, so those payloads are never needed again.
  void trimPayloads(size_t s) {
    if (!kStorePayloads || s == me_) return;
    Origin &o = origins_[s];
    while (o.payloadBase < o.allDone && !o.payloads.empty()) {
      o.payloads.pop_front();
      o.payloadBase++;
    }
    if (o.payloads.empty()) o.payloadBase = std::max(o.payloadBase, o.allDone);
  }

  // One DATA packet with k <= 8 messages of origin s (k = 0: header only) to peer d.
  void sendData(size_t s, size_t d, const uint32_t *seqs, unsigned k) {
    if (stopFlag) return;
    const Origin &o = origins_[s];
    uint8_t pkt[kSlot];
    pkt[0] = kData;
    pkt[1] = static_cast<uint8_t>(me_);
    pkt[2] = static_cast<uint8_t>(s);
    put4(pkt + 4, o.stable);
    put4(pkt + 8, o.allDone);
    size_t off = kDataHeader;
    uint8_t cnt = 0;
    for (unsigned i = 0; i < k; i++) {
      if (kSlot - off < 6) break;
      int len = payload(s, seqs[i], pkt + off + 6, kSlot - off - 6);
      if (len < 0) continue;
      put4(pkt + off, seqs[i]);
      put2(pkt + off + 4, static_cast<uint16_t>(len));
      off += 6 + static_cast<size_t>(len);
      cnt++;
    }
    if (k && !cnt) return;
    pkt[3] = cnt;
    Stream &st = stream(s, d);
    st.sentStable = std::max(st.sentStable, o.stable);
    st.lastSent = Clock::now();
    sendto(sock_, pkt, off, 0, reinterpret_cast<const sockaddr *>(&addrs_[d]), sizeof(sockaddr_in));
  }

  // Send on stream (s, d) every message I have that d has not acked yet, inside d's window [ackLow, ackLow + W),
  // skipping what everyone has (< allDone). Stops at the first message I don't have, so sentHigh never skips a gap.
  // If there was nothing to send but d doesn't know my latest stable mark yet, send a header-only packet.
  void push(size_t s, size_t d, Clock::time_point now) {
    if (!sending(s)) return;
    const Origin &o = origins_[s];
    Stream &st = stream(s, d);
    bool wasIdle = st.sentHigh <= st.ackLow;
    uint32_t seq = std::max({st.sentHigh, st.ackLow, o.allDone});
    uint32_t batch[kMaxBatch];
    unsigned k = 0;
    bool sent = false;
    while (seq >= st.ackLow && seq - st.ackLow < W && seq - st.peerNext < W && has(s, seq)) {
      if (!st.acked[seq % W]) {
        batch[k++] = seq;
        if (k == kMaxBatch) {
          sendData(s, d, batch, k);
          k = 0;
          sent = true;
        }
      }
      seq++;
    }
    if (k) {
      sendData(s, d, batch, k);
      sent = true;
    }
    if (seq > st.sentHigh) st.sentHigh = seq;
    if (!sent && st.peerStable < o.stable && st.sentStable < o.stable) {
      sendData(s, d, nullptr, 0);
      sent = true;
    }
    if (sent && wasIdle) st.lastProgress = now; // the timer starts when the stream goes from idle to busy
  }

  // New messages, an opened window or a new stable mark: push those origins on all their streams.
  void pushDirty(Clock::time_point now) {
    for (size_t s : dirty_) {
      dirtyFlag_[s] = 0;
      trimPayloads(s);
      for (size_t d : peers_) push(s, d, now);
    }
    dirty_.clear();
  }

  // Every kScanEvery: (1) switch lazy relay on/off per origin; (2) stubborn links: resend every unacked in-flight
  // message of a stream whose timer expired (Algorithm 2.1), or the header if the peer lacks my stable/allDone.
  void scan(Clock::time_point now) {
    // Suspect only right after reading everything queued on the socket: a process that was descheduled for a
    // while would otherwise "hear nothing" just because it has not read its packets yet.
    for (size_t s : peers_) {
      if (!drained_) break;
      Origin &o = origins_[s];
      bool relay = has(s, o.allDone) && now - o.lastHeard >= o.suspectAfter;
      if (relay && !o.relay) markDirty(s);
      o.relay = relay;
    }
    for (size_t s : ids_) {
      if (!sending(s)) continue;
      const Origin &o = origins_[s];
      for (size_t d : peers_) {
        Stream &st = stream(s, d);
        // allDone updates only travel here (at most one header per stream per RTO): they are not urgent.
        bool needed = st.sentHigh > st.ackLow || st.peerStable < o.stable || st.peerAllDone < o.allDone;
        if (!needed || now - st.lastProgress < st.rto) {
          if (s == me_ && st.peerAllDone < myNext_ && now - st.lastSent >= kKeepalive) sendData(s, d, nullptr, 0);
          continue;
        }
        st.lastProgress = now;
        st.rto = std::min<Clock::duration>(st.rto * 2, kMaxRTO);
        uint32_t batch[kMaxBatch];
        unsigned k = 0;
        bool sent = false;
        for (uint32_t seq = std::max(st.ackLow, o.allDone); seq < st.sentHigh && !stopFlag; seq++) {
          if (st.acked[seq % W] || !has(s, seq)) continue;
          batch[k++] = seq;
          if (k == kMaxBatch) {
            sendData(s, d, batch, k);
            k = 0;
            sent = true;
          }
        }
        if (k) {
          sendData(s, d, batch, k);
          sent = true;
        }
        if (!sent) sendData(s, d, nullptr, 0);
      }
    }
  }

  // My own origin: stable = majority-th largest "has every seq < x" (me: myNext), allDone = min over peers of
  // what they have AND know is stable. Then deliver my own messages and push the new marks.
  void updateMyMarks() {
    Origin &o = origins_[me_];
    vals_.clear();
    vals_.push_back(myNext_);
    uint32_t all = myNext_;
    for (size_t d : peers_) {
      const Stream &st = stream(me_, d);
      vals_.push_back(st.ackLow);
      all = std::min(all, std::min(st.ackLow, st.peerStable));
    }
    size_t majority = n_ / 2 + 1; // Algorithm 3.5: #ack > N/2
    std::nth_element(vals_.begin(), vals_.begin() + static_cast<long>(majority - 1), vals_.end(), std::greater<>());
    uint32_t stable = vals_[majority - 1];
    if (stable > o.stable) {
      o.stable = stable;
      touched(me_);
      markDirty(me_);
    }
    o.allDone = std::max(o.allDone, all);
    if (peers_.empty()) tryDeliver(me_);
  }

  // candeliver (Algorithm 3.5) in FIFO order (Algorithm 3.12): I have m, and a majority has it:
  // either I counted more than N/2 copies, or the origin's stable mark covers it.
  void tryDeliver(size_t s) {
    Origin &o = origins_[s];
    while (true) {
      auto &a = o.acks[o.deliverNext % W];
      if (!a[me_] || (o.deliverNext >= o.stable && a.count() * 2 <= n_)) return;
      log_.deliver(s, o.deliverNext);
      a.reset();
      o.deliverNext++; // for s == me my window slid: broadcastNew() sends more at the next loop iteration
    }
  }

  // DATA from peer p about origin s: take the header's marks, record ack[m] bits.
  void onData(const uint8_t *buf, size_t n, Clock::time_point now) {
    size_t p = buf[1], s = buf[2];
    if (n < kDataHeader || !knownPeer(p) || !knownOrigin(s)) return;
    Origin &o = origins_[s];
    if (s != me_) { // the origin is the authority on its own marks
      o.stable = std::max(o.stable, get4(buf + 4));
      uint32_t all = get4(buf + 8);
      if (all > o.allDone) {
        o.allDone = all;
        trimPayloads(s);
      }
      if (p == s) { // the origin is alive: stop suspecting it; if we did, that was false: wait longer next time
        if (o.relay) o.suspectAfter += kRelayAfter;
        o.lastHeard = now;
        o.relay = false;
      }
      tryDeliver(s); // a new stable mark slides my window first, so this packet's messages fit in it
    }
    size_t off = kDataHeader;
    for (unsigned i = 0; i < buf[3] && i < kMaxBatch; i++) {
      if (n - off < 6) break;
      uint32_t seq = get4(buf + off);
      size_t len = get2(buf + off + 4);
      if (n - off - 6 < len) break;
      const uint8_t *pl = buf + off + 6;
      off += 6 + len;
      if (seq < o.deliverNext || seq - o.deliverNext >= W) continue; // delivered (the ACK covers it) or beyond the window
      if (s == me_ && seq >= myNext_) continue;                       // I never broadcast it: drop (FRB3)
      auto &a = o.acks[seq % W];
      if (!a[me_]) {
        a[me_] = true;
        storePayload(s, seq, pl, len);
        if (o.relay) markDirty(s); // relaying (Algorithm 3.4 "forward") only in lazy-relay mode
      }
      a[p] = true;
    }
    touched(s);
    if (!ackFlag_[p * stride_ + s]) {
      ackFlag_[p * stride_ + s] = 1;
      toAck_.emplace_back(p, s);
    }
  }

  // ACK from peer d about my stream (s, d): slide the window, mark out-of-order acks (as the M1 sender).
  void onAck(const uint8_t *buf, size_t n, Clock::time_point now) {
    size_t d = buf[1], s = buf[2];
    if (n != ackSize() || !knownPeer(d) || !knownOrigin(s)) return;
    uint32_t low = get4(buf + 3);
    if (low == 0) return;
    Stream &st = stream(s, d);
    bool progress = false;     // anything new: push again (the window may have opened)
    bool dataProgress = false; // new messages acked: only this restarts the retransmission timer (a keepalive's
                               // ACK must not, or a lost message would never be retransmitted)
    uint32_t peerNext = get4(buf + 7), peerStable = get4(buf + 11), peerAllDone = get4(buf + 15);
    if (peerNext > st.peerNext) {
      st.peerNext = peerNext;
      progress = true;
    }
    if (peerStable > st.peerStable) {
      st.peerStable = peerStable;
      progress = true;
    }
    st.peerAllDone = std::max(st.peerAllDone, peerAllDone);
    if (low > st.ackLow) {
      if (low - st.ackLow >= W) {
        st.acked.reset();
      } else {
        for (uint32_t q = st.ackLow; q != low; q++) st.acked[q % W] = false;
      }
      st.ackLow = low;
      progress = dataProgress = true;
    }
    for (unsigned w = 0; w < W / 32; w++) {
      uint32_t bits = get4(buf + kAckHeader + 4 * w);
      for (uint32_t seq = low + 1 + 32 * w; bits != 0; bits >>= 1, seq++) {
        if ((bits & 1) && seq >= st.ackLow && seq - st.ackLow < W && !st.acked[seq % W]) {
          st.acked[seq % W] = true;
          progress = dataProgress = true;
        }
      }
    }
    if (st.sentHigh < st.ackLow) st.sentHigh = st.ackLow;
    if (dataProgress) st.lastProgress = now;
    if (progress) {
      st.rto = kRTO; // the peer answers: back to the base timeout
      if (s == me_) marksChanged_ = true;
      push(s, d, now); // the window may have opened
    }
  }

  // ACK for stream (s, p): what I received from p (seqs below deliverNext are delivered: p can stop sending them),
  // plus the stable mark I know for s.
  size_t buildAck(size_t p, size_t s, uint8_t *out) const {
    const Origin &o = origins_[s];
    uint32_t end = o.deliverNext + W;
    uint32_t low = o.deliverNext;
    while (low != end && o.acks[low % W][p]) low++;
    out[0] = kAck;
    out[1] = static_cast<uint8_t>(me_);
    out[2] = static_cast<uint8_t>(s);
    put4(out + 3, low);
    put4(out + 7, o.deliverNext);
    put4(out + 11, o.stable);
    put4(out + 15, o.allDone);
    uint32_t mask[kMaxWindow / 32] = {};
    for (uint32_t i = 0; i + 1 < W; i++) {
      uint32_t seq = low + 1 + i;
      if (seq >= end) break;
      if (o.acks[seq % W][p]) mask[i / 32] |= uint32_t{1} << (i % 32);
    }
    for (unsigned w = 0; w < W / 32; w++) put4(out + kAckHeader + 4 * w, mask[w]);
    return ackSize();
  }

  // Read up to 64 packets (recvmmsg, as in M1), handle them, deliver what became deliverable, ACK every
  // (sender, origin) pair seen (duplicates included, since ACKs can be lost), all ACKs in one sendmmsg.
  // Ref: https://man7.org/linux/man-pages/man2/recvmmsg.2.html
  void receiveBurst(Clock::time_point now) {
    static uint8_t in[kBurst][kSlot];
    static uint8_t out[kBurst][kMaxAck];
    iovec inIov[kBurst], outIov[kBurst];
    mmsghdr inMsg[kBurst], outMsg[kBurst];

    for (unsigned i = 0; i < kBurst; i++) {
      inIov[i] = {in[i], kSlot};
      inMsg[i] = {};
      inMsg[i].msg_hdr.msg_iov = &inIov[i];
      inMsg[i].msg_hdr.msg_iovlen = 1;
    }
    int got = recvmmsg(sock_, inMsg, kBurst, MSG_DONTWAIT, nullptr);
    drained_ = got < static_cast<int>(kBurst);
    if (got <= 0 || stopFlag) return;

    for (int i = 0; i < got; i++) {
      size_t n = inMsg[i].msg_len;
      if (n < 3 || (inMsg[i].msg_hdr.msg_flags & MSG_TRUNC)) continue;
      if (in[i][0] == kData) onData(in[i], n, now);
      else if (in[i][0] == kAck) onAck(in[i], n, now);
    }
    if (marksChanged_) {
      marksChanged_ = false;
      updateMyMarks();
    }

    for (size_t s : touched_) {
      touchedFlag_[s] = 0;
      tryDeliver(s);
    }
    touched_.clear();

    unsigned k = 0;
    for (auto [p, s] : toAck_) {
      ackFlag_[p * stride_ + s] = 0;
      outIov[k] = {out[k], buildAck(p, s, out[k])};
      outMsg[k] = {};
      outMsg[k].msg_hdr.msg_name = const_cast<sockaddr_in *>(&addrs_[p]); // sendmmsg wants a non-const pointer
      outMsg[k].msg_hdr.msg_namelen = sizeof(sockaddr_in);
      outMsg[k].msg_hdr.msg_iov = &outIov[k];
      outMsg[k].msg_hdr.msg_iovlen = 1;
      k++;
    }
    toAck_.clear();
    if (k && !stopFlag) sendmmsg(sock_, outMsg, k, 0);
  }

  int sock_;
  const std::vector<sockaddr_in> &addrs_;
  std::vector<size_t> ids_, peers_;
  size_t me_;
  uint32_t m_, myNext_ = 1;
  size_t n_, stride_;
  Logger &log_;
  std::vector<Origin> origins_;
  std::vector<Stream> streams_; // streams_[s * stride_ + d]
  std::vector<uint8_t> dirtyFlag_, touchedFlag_, ackFlag_;
  std::vector<size_t> dirty_, touched_;
  std::vector<std::pair<size_t, size_t>> toAck_;
  std::vector<uint32_t> vals_;
  bool marksChanged_ = false;
  bool drained_ = false; // the last receive emptied the socket
};

} // namespace

int main(int argc, char **argv) {
  // Block SIGINT/SIGTERM in every thread; main collects them with sigwait() (same scheme as M1).
  sigset_t sigs;
  sigemptyset(&sigs);
  sigaddset(&sigs, SIGINT);
  sigaddset(&sigs, SIGTERM);
  pthread_sigmask(SIG_BLOCK, &sigs, nullptr);

  Parser parser(argc, argv);
  parser.parse();

  // Config: one line "m" (number of messages each process broadcasts).
  unsigned long m = 0;
  std::ifstream cfg(parser.configPath());
  if (!(cfg >> m) || m == 0 || m > UINT32_MAX / 2) return 1;

  size_t maxId = 0;
  auto hosts = parser.hosts();
  std::vector<size_t> ids;
  for (auto &h : hosts) {
    maxId = std::max(maxId, h.id);
    ids.push_back(h.id);
  }
  if (maxId > kMaxProcs) return 1;
  std::vector<sockaddr_in> addrs(maxId + 1);
  for (auto &h : hosts) {
    addrs[h.id].sin_family = AF_INET;
    addrs[h.id].sin_addr.s_addr = h.ip;
    addrs[h.id].sin_port = h.port;
  }
  size_t myId = parser.id();
  if (myId == 0 || myId > maxId) return 1;

  W = windowFor(hosts.size());

  int sock = socket(AF_INET, SOCK_DGRAM, 0);
  sockaddr_in me{};
  me.sin_family = AF_INET;
  me.sin_addr.s_addr = htonl(INADDR_ANY);
  me.sin_port = addrs[myId].sin_port;
  if (sock < 0 || bind(sock, reinterpret_cast<sockaddr *>(&me), sizeof me) < 0) return 1;

  Logger log(parser.outputPath());
  Node node(sock, addrs, ids, myId, static_cast<uint32_t>(m), log);
  std::thread worker([&] { node.run(); });

  int sig;
  sigwait(&sigs, &sig);
  stopFlag = true;
  worker.join();
  log.flush();
  return 0;
}
