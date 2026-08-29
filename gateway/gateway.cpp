// Standing exchange process, item 10 (PERFORMANCE.md TODO), plus a
// write-ahead log for durability (see the "production vs dummy benchmark"
// discussion, PERFORMANCE.md's WAL section). Every other binary in this
// repo is a benchmark or correctness harness that runs once and exits;
// this is the first one that starts, stays up, survives a crash, and
// serves connections until told to stop.
//
// 1 gateway thread: epoll over every client socket, single producer into
// shard.h's 1 shard (shard.h is explicit that 2 producers on 1 lane
// corrupts state, so multiplexing N connections onto 1 thread -> 1 lane is
// the only safe shape here, not N threads). The shard's own matching
// worker is the second thread, spawned by ShardedExchange::start().
//
// Deliberately not a throughput benchmark: bench_pipeline.cpp already owns
// that number, and a real execution() callback puts the execution-report
// path back in the hot loop that LTO deletes in every other bench here
// (see CMakeLists.txt's execution() comment) - those numbers wouldn't
// transfer anyway. This is a liveness/correctness check: does it start,
// accept, match, report, survive a crash, shut down clean.
//
// Fixed 4-symbol table (AAPL/MSFT/GOOG/AMZN), not the ITCH-scale symbol
// universe: proving multi-symbol routing works doesn't need a real
// universe, and a config format for one is out of scope here.
//
// Durability: commands (not executions - see wal.h) are staged, then
// committed as one group per epoll iteration - 1 write() + 1 fdatasync()
// per batch, not per order. Ack/CancelAck only go out after the commit
// that made them durable returns; the actual exch.submit()/cancel() calls
// (what makes matching happen) also wait for that commit, not just the
// ack - otherwise a pre-crash match could be reported to a counterparty
// and then evaporate on replay. QC_WAL_SYNC=0 skips the fdatasync (still
// writes) - env-gated the same way QC_RT is, to measure durability's own
// throughput cost instead of asserting it.
//
// Pre-trade risk checks, in handleNewOrder(), before staging into gPending
// - a rejected order never enters the WAL, so the checks land on the
// accept path only, not on every replayed/recovered order too:
//   - price collar: reject a limit more than kPriceCollarPct from the
//     symbol's last traded price. State (gLastTradePrice) updates in
//     drainExecutions(), gateway thread only - execution() runs on the
//     shard thread and must never be read from cross-thread here.
//   - max order size / max notional: pure per-order arithmetic, no state.
//   - position limit: caps a session's gross RESTING exposure (sum of
//     accepted-and-not-yet-cancelled order sizes, signed by side) per
//     symbol. Approximation, stated not hidden: this repo can't correlate
//     a fill back to the order it filled (t_execution carries no order
//     id, see gateway_wire.h's ExecutionMsg comment) - so a partially or
//     fully filled resting order still counts at its full original size
//     until explicitly cancelled. Conservative in the safe direction
//     (over-restrictive, never under), not precise net position.
//   - self-trade prevention: implemented via OrderBook::setSelfTradeCheck()
//     (order_book.h), an opt-in hook registered below, off by default for
//     every other caller. Policy: cancel the resting order instead of
//     matching it, same as an explicit cancel(); the incoming order keeps
//     matching against the rest of the book. No notification path exists
//     for the affected session (t_execution carries no order id, same gap
//     as the position-limit approximation above) - stated, not hidden.

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>
#include <unordered_map>
#include <vector>

#include "cpu_topology.h"
#include "gateway_wire.h"
#include "shard.h"
#include "spsc_queue.h"
#include "wal.h"

namespace {

constexpr const char* kSymbols[] = {"AAPL", "MSFT", "GOOG", "AMZN"};
constexpr int kNumSymbols = 4;
constexpr int kMaxEvents = 64;
constexpr int kEpollTimeoutMs = 5;
constexpr int kMaxDrainPerLoop = 8192;
constexpr size_t kWalPreallocateBytes = 256ull * 1024 * 1024;

// Risk-check constants. Fixed here, not configurable: proving the checks
// exist and are measurable, not building a real risk-config system.
constexpr int kPriceCollarPct = 10;  // reject a limit >10% from last trade
constexpr uint32_t kMaxOrderSize = 100000;   // shares/units per order
constexpr uint64_t kMaxNotional = 10000000;  // price(2dp) * size, per order
constexpr int64_t kPositionLimit =
    500000;  // gross resting exposure, per session per symbol

std::atomic<bool> gStop{false};
void onSignal(int) { gStop.store(true, std::memory_order_relaxed); }

// Shard-thread -> gateway-thread handoff for execution reports. execution()
// runs on the shard's matching worker; writing to a client socket there
// would stall matching on network backpressure, so it only ever pushes
// here, gateway thread's loop drains it and owns every send().
struct ExecReport {
  int fd = 0;
  char symbol[4] = {0, 0, 0, 0};
  uint8_t side = 0;
  uint16_t price = 0;
  uint32_t size = 0;
};
// Capacity 65536 (was 4096): profiling under bench_gateway_load found
// execution()'s producer-side spin-yield (below) accounting for 22.7% of
// total syscall time, ~5.9 sched_yield() calls per execution report
// delivered - the matching thread outruns the gateway thread's
// epoll-paced drain cadence often enough to fill a 4096-deep queue in
// bursts. Raising capacity gives the drain side more slack to catch up
// without the producer ever blocking on it.
SpscQueue<ExecReport, 65536> gOutbound;

Field makeSymbolField(const char* s) {
  Field f;
  std::memcpy(f.data(), s, 4);
  return f;
}

int findSymbol(const char sym[4]) {
  for (int i = 0; i < kNumSymbols; ++i) {
    if (std::memcmp(sym, kSymbols[i], 4) == 0) return i;
  }
  return -1;
}

struct OpenOrder {
  uint32_t symbolId;
  uint64_t exchangeOrderId;
  uint8_t side;  // needed to reverse restingExposure correctly on cancel
  uint32_t size;
};

struct Session {
  int fd = -1;
  std::vector<uint8_t> recvBuf;
  size_t recvPos = 0;
  std::vector<uint8_t> sendBuf;
  size_t sendPos = 0;
  bool wantWrite = false;
  // Every order still live on this session, so a disconnect can cancel
  // them all instead of leaking arena slots forever - also the position
  // limit's only record of what's resting (see the file header comment's
  // "conservative, not precise" note).
  std::vector<OpenOrder> openOrders;
  // Gross resting exposure per symbol, signed by side (+ = net buy, - =
  // net sell). Position-limit check reads/writes this on the gateway
  // thread only, same as everything else touching Session.
  int64_t restingExposure[kNumSymbols] = {0};
};

std::unordered_map<int, Session> gSessions;
std::unordered_map<uint64_t, int> gOrderOwner;  // exchangeOrderId -> owning fd
uint32_t gOrdersSubmitted[kNumSymbols] = {0};
// Last traded price per symbol, for the price-collar check. Written only
// in drainExecutions() (gateway thread) - execution() runs on the shard's
// matching worker and must never touch this directly.
uint16_t gLastTradePrice[kNumSymbols] = {0};

wal::Wal gWal;
bool gWalSync = true;

// 1 staged command + who to notify once it's durable and applied. For a
// staged Cancel, clientOrderId is unused - CancelAck just echoes the
// exchangeOrderId already in entry.orderid. fd == -1 means "notify nobody"
// (used by closeSession's disconnect cleanup: the session is already gone).
struct PendingOp {
  wal::Entry entry;
  int fd;
  uint32_t clientOrderId;
};
std::vector<PendingOp> gPending;

int gEpollFd = -1;

void epollMod(int fd, uint32_t events) {
  epoll_event ev{};
  ev.events = events;
  ev.data.fd = fd;
  epoll_ctl(gEpollFd, EPOLL_CTL_MOD, fd, &ev);
}

// Best-effort flush of a session's pending outbound bytes. Appends to
// sendBuf first, so a slow/blocked client never loses a message - it just
// backs up in memory until the socket drains or the client disconnects.
void queueAndFlush(Session& s, const uint8_t* frame, size_t len) {
  s.sendBuf.insert(s.sendBuf.end(), frame, frame + len);
  while (s.sendPos < s.sendBuf.size()) {
    const ssize_t sent = send(s.fd,
                              s.sendBuf.data() + s.sendPos,
                              s.sendBuf.size() - s.sendPos,
                              MSG_NOSIGNAL);
    if (sent > 0) {
      s.sendPos += static_cast<size_t>(sent);
      continue;
    }
    if (sent < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;
    return;  // real error or peer gone: leave buffered, disconnect handling picks it up
  }
  if (s.sendPos == s.sendBuf.size()) {
    s.sendBuf.clear();
    s.sendPos = 0;
    if (s.wantWrite) {
      s.wantWrite = false;
      epollMod(s.fd, EPOLLIN);
    }
  } else if (!s.wantWrite) {
    s.wantWrite = true;
    epollMod(s.fd, EPOLLIN | EPOLLOUT);
  }
}

// Applies every staged command that just became durable (or, if the log
// commit itself failed, tells every pending op's caller no instead of
// silently dropping them). This is the only place exch.submit()/cancel()
// get called for live traffic - matching only advances once a batch is
// both logged and synced, not before, so a pre-crash execution report can
// never be sent for a trade that replay would later fail to reconstruct.
void commitPending(OB::ShardedExchange& exch) {
  if (gPending.empty()) return;

  std::vector<wal::Entry> entries;
  entries.reserve(gPending.size());
  for (const PendingOp& op : gPending) entries.push_back(op.entry);

  if (!gWal.commit(entries, gWalSync)) {
    // Log full (see wal.h: no dynamic growth) or a write failed. Nothing
    // in this batch is durable, so nothing in it may be applied - tell
    // every caller no rather than silently dropping half a batch.
    for (const PendingOp& op : gPending) {
      if (op.fd < 0) continue;
      auto it = gSessions.find(op.fd);
      if (it == gSessions.end()) continue;
      uint8_t out[16];
      if (op.entry.type == wal::EntryType::kAdd) {
        gw::encode_reject(out,
                          {op.clientOrderId, gw::RejectReason::kArenaFull});
        queueAndFlush(it->second, out, gw::kRejectLen + 2);
      } else {
        gw::encode_cancel_reject(
            out, {op.entry.orderid, gw::RejectReason::kArenaFull});
        queueAndFlush(it->second, out, gw::kCancelRejectLen + 2);
      }
    }
    gPending.clear();
    return;
  }

  for (const PendingOp& op : gPending) {
    uint8_t out[16];
    if (op.entry.type == wal::EntryType::kAdd) {
      const t_orderid exchangeOrderId =
          exch.submit(op.entry.symbolId, op.entry.order);
      gOrderOwner[exchangeOrderId] = op.fd;
      if (op.fd >= 0) {
        auto it = gSessions.find(op.fd);
        if (it != gSessions.end()) {
          it->second.openOrders.push_back(OpenOrder{op.entry.symbolId,
                                                    exchangeOrderId,
                                                    op.entry.order.side,
                                                    op.entry.order.size});
          gw::encode_ack(out, {op.clientOrderId, exchangeOrderId});
          queueAndFlush(it->second, out, gw::kAckLen + 2);
        }
      }
    } else {
      exch.cancel(op.entry.symbolId, op.entry.orderid);
      gOrderOwner.erase(op.entry.orderid);
      if (op.fd >= 0) {
        auto it = gSessions.find(op.fd);
        if (it != gSessions.end()) {
          gw::encode_cancel_ack(out, op.entry.orderid);
          queueAndFlush(it->second, out, gw::kCancelAckLen + 2);
        }
      }
    }
  }
  gPending.clear();

  // Flushes shard.h's lane (auto-flush only triggers every kBatchSize=256
  // commands, see shard.h's submitOrder()) and waits for the matcher to
  // actually process this batch. Commit time is the natural flush point:
  // doing it here instead of per-read-event means 1 drain per WAL commit,
  // not 1 per socket read.
  exch.drain();
}

// Cancels every order this session still has resting, then drops it. Goes
// through the same stage+commit path as live traffic (fd = -1: nobody to
// notify, the session is already gone) - not a direct exch.cancel() call,
// or the cancel wouldn't be durable and a crash right after a disconnect
// could resurrect an order the client believes is gone.
void closeSession(OB::ShardedExchange& exch, int fd) {
  auto it = gSessions.find(fd);
  if (it == gSessions.end()) return;
  for (const OpenOrder& o : it->second.openOrders) {
    wal::Entry entry;
    entry.type = wal::EntryType::kCancel;
    entry.symbolId = o.symbolId;
    entry.orderid = o.exchangeOrderId;
    gPending.push_back(PendingOp{entry, -1, 0});
  }
  epoll_ctl(gEpollFd, EPOLL_CTL_DEL, fd, nullptr);
  close(fd);
  gSessions.erase(it);
  commitPending(
      exch);  // out-of-cycle commit: don't leave a disconnect's cancels pending
}

void handleNewOrder(Session& s,
                    const uint8_t* body,
                    const uint32_t symbolIds[kNumSymbols]) {
  const gw::NewOrderMsg m = gw::decode_new_order(body);
  uint8_t out[16];
  const int symIdx = findSymbol(m.symbol);
  if (symIdx < 0) {
    gw::encode_reject(out, {m.clientOrderId, gw::RejectReason::kUnknownSymbol});
    queueAndFlush(s, out, gw::kRejectLen + 2);
    return;
  }
  if (m.price < OB::kMinPrice) {
    gw::encode_reject(out, {m.clientOrderId, gw::RejectReason::kBadPrice});
    queueAndFlush(s, out, gw::kRejectLen + 2);
    return;
  }
  if (m.size > kMaxOrderSize) {
    gw::encode_reject(out, {m.clientOrderId, gw::RejectReason::kMaxOrderSize});
    queueAndFlush(s, out, gw::kRejectLen + 2);
    return;
  }
  if (static_cast<uint64_t>(m.price) * static_cast<uint64_t>(m.size) >
      kMaxNotional) {
    gw::encode_reject(out, {m.clientOrderId, gw::RejectReason::kMaxNotional});
    queueAndFlush(s, out, gw::kRejectLen + 2);
    return;
  }
  const uint16_t lastPrice = gLastTradePrice[symIdx];
  if (lastPrice > 0) {
    // |price - lastPrice| / lastPrice > kPriceCollarPct%, done in integer
    // math to avoid a float in the accept path: price*100 vs
    // lastPrice*(100 ± collar).
    const int64_t diff =
        static_cast<int64_t>(m.price) - static_cast<int64_t>(lastPrice);
    const int64_t limit =
        static_cast<int64_t>(lastPrice) * kPriceCollarPct / 100;
    if (diff > limit || -diff > limit) {
      gw::encode_reject(out, {m.clientOrderId, gw::RejectReason::kPriceCollar});
      queueAndFlush(s, out, gw::kRejectLen + 2);
      return;
    }
  }
  {
    const int64_t delta = m.side == 0 ? static_cast<int64_t>(m.size)
                                      : -static_cast<int64_t>(m.size);
    const int64_t newExposure = s.restingExposure[symIdx] + delta;
    if (newExposure > kPositionLimit || newExposure < -kPositionLimit) {
      gw::encode_reject(out,
                        {m.clientOrderId, gw::RejectReason::kPositionLimit});
      queueAndFlush(s, out, gw::kRejectLen + 2);
      return;
    }
  }
  if (gOrdersSubmitted[symIdx] >= static_cast<uint32_t>(OB::kMaxNumOrders)) {
    // Boundary rejection, not a hot-path change: OrderBook's arena has no
    // bounds check by design (order_book.h), so a standing service that
    // never resets must refuse admission here instead, or a long-running
    // symbol eventually walks curOrderID_ past kMaxNumOrders and corrupts
    // adjacent OrderBook members. See PERFORMANCE.md item 10. Checked and
    // reserved here, at validation time, not at commit time: 2 Adds for
    // the same symbol staged in 1 batch must each see the other's
    // reservation, or both could pass a check performed only once at
    // commit and together overflow the arena.
    gw::encode_reject(out, {m.clientOrderId, gw::RejectReason::kArenaFull});
    queueAndFlush(s, out, gw::kRejectLen + 2);
    return;
  }
  ++gOrdersSubmitted[symIdx];
  // Reserved here, at validation time, same reasoning as gOrdersSubmitted
  // just above: 2 Adds for the same session+symbol staged in 1 batch must
  // each see the other's exposure, or both could pass a check performed
  // once and together exceed the position limit.
  s.restingExposure[symIdx] += m.side == 0 ? static_cast<int64_t>(m.size)
                                           : -static_cast<int64_t>(m.size);

  wal::Entry entry;
  entry.type = wal::EntryType::kAdd;
  entry.symbolId = symbolIds[symIdx];
  entry.order.symbol = makeSymbolField(kSymbols[symIdx]);
  entry.order.side = m.side;
  entry.order.price = m.price;
  entry.order.size = m.size;
  // Session's fd doubles as its routing tag: execution() (this file, below)
  // decodes it back out of exec.trader to know which socket a fill belongs
  // to. Only correlation vehicle available - t_execution carries no order
  // id at all, see gateway_wire.h's ExecutionMsg comment.
  std::memcpy(entry.order.trader.data(), &s.fd, 4);
  gPending.push_back(PendingOp{entry, s.fd, m.clientOrderId});
}

void handleCancel(Session& s, const uint8_t* body) {
  const uint64_t exchangeOrderId = gw::decode_cancel_order(body);
  uint8_t out[16];
  auto ownerIt = gOrderOwner.find(exchangeOrderId);
  if (ownerIt == gOrderOwner.end()) {
    gw::encode_cancel_reject(
        out, {exchangeOrderId, gw::RejectReason::kUnknownOrder});
    queueAndFlush(s, out, gw::kCancelRejectLen + 2);
    return;
  }
  if (ownerIt->second != s.fd) {
    // Engine's cancel(t_orderid) takes a bare id, no ownership concept -
    // any caller could cancel any order. The gateway is the boundary that
    // enforces a session can only cancel what it opened.
    gw::encode_cancel_reject(out,
                             {exchangeOrderId, gw::RejectReason::kNotOwner});
    queueAndFlush(s, out, gw::kCancelRejectLen + 2);
    return;
  }
  uint32_t symbolId = 0;
  for (auto it = s.openOrders.begin(); it != s.openOrders.end(); ++it) {
    if (it->exchangeOrderId == exchangeOrderId) {
      symbolId = it->symbolId;
      // Reverses the position-limit reservation handleNewOrder made at
      // accept time. Approximation, same as the header comment notes: if
      // this order already partially or fully filled, its true remaining
      // resting size is smaller than `size` - reversing the full original
      // amount stays conservative (frees less headroom than truly
      // available), never the unsafe direction.
      s.restingExposure[symbolId] -= it->side == 0
                                         ? static_cast<int64_t>(it->size)
                                         : -static_cast<int64_t>(it->size);
      s.openOrders.erase(it);
      break;
    }
  }
  wal::Entry entry;
  entry.type = wal::EntryType::kCancel;
  entry.symbolId = symbolId;
  entry.orderid = exchangeOrderId;
  gPending.push_back(PendingOp{entry, s.fd, 0});
}

void handleReadable(OB::ShardedExchange& exch,
                    int fd,
                    const uint32_t symbolIds[kNumSymbols]) {
  auto it = gSessions.find(fd);
  if (it == gSessions.end()) return;
  Session& s = it->second;

  uint8_t buf[4096];
  for (;;) {
    const ssize_t got = recv(fd, buf, sizeof(buf), 0);
    if (got > 0) {
      s.recvBuf.insert(s.recvBuf.end(), buf, buf + got);
      if (got < static_cast<ssize_t>(sizeof(buf)))
        break;  // drained the socket for now
      continue;
    }
    if (got == 0) {
      closeSession(exch, fd);
      return;
    }  // peer closed
    if (errno == EAGAIN || errno == EWOULDBLOCK) break;
    closeSession(exch, fd);
    return;
  }

  while (s.recvBuf.size() - s.recvPos >= 2) {
    const uint16_t len = gw::get_u16(s.recvBuf.data() + s.recvPos);
    if (s.recvBuf.size() - s.recvPos < 2u + len)
      break;  // frame not fully arrived yet
    const uint8_t* body = s.recvBuf.data() + s.recvPos + 2;
    const uint8_t type = body[0];
    if (type == gw::kNewOrder)
      handleNewOrder(s, body, symbolIds);
    else if (type == gw::kCancelOrder)
      handleCancel(s, body);
    s.recvPos += 2 + len;
  }
  if (s.recvPos > 0) {
    s.recvBuf.erase(s.recvBuf.begin(),
                    s.recvBuf.begin() + static_cast<long>(s.recvPos));
    s.recvPos = 0;
  }
  // No exch.drain() here anymore: staged ops from this read only actually
  // submit/cancel/match at commitPending() (see main()'s loop), which is
  // also where the drain now happens - once per WAL commit, not once per
  // socket read.
}

void drainExecutions() {
  ExecReport rep;
  int drained = 0;
  while (drained < kMaxDrainPerLoop && gOutbound.pop(rep)) {
    // Price-collar state: gateway-thread-only write, matches the file
    // header comment - execution() (shard thread) never touches this.
    const int symIdx = findSymbol(rep.symbol);
    if (symIdx >= 0) gLastTradePrice[symIdx] = rep.price;
    auto it = gSessions.find(rep.fd);
    if (it != gSessions.end()) {
      uint8_t out[16];
      gw::ExecutionMsg m;
      std::memcpy(m.symbol, rep.symbol, 4);
      m.side = rep.side;
      m.price = rep.price;
      m.size = rep.size;
      gw::encode_execution(out, m);
      queueAndFlush(it->second, out, gw::kExecutionLen + 2);
    }
    ++drained;
  }
}

// Startup recovery: replays every command from a prior run's log straight
// into the (still-preloaded, not yet start()'d) ShardedExchange - same
// preload-then-start pattern bench_sharded.cpp uses for its matching-only
// benchmark. Matching is deterministic (fixed arena, monotonic
// curOrderID_, FIFO per level, no clock/RNG), so replaying the same
// commands rebuilds the identical book with no client connections
// involved at all.
bool replayWal(OB::ShardedExchange& exch,
               const uint32_t symbolIds[kNumSymbols]) {
  if (!gWal.hasExisting()) return true;
  long long replayed = 0;
  const bool ok = gWal.replay([&](const wal::Entry& entry) {
    // symbolId in a logged entry is already the exch-assigned id (from
    // registerSymbolOnShard at startup, always the same 0..3 order since
    // kSymbols is fixed), not an index needing translation.
    const int symIdx = static_cast<int>(entry.symbolId);
    if (symIdx < 0 || symIdx >= kNumSymbols) return false;
    if (entry.type == wal::EntryType::kAdd) {
      if (gOrdersSubmitted[symIdx] >=
          static_cast<uint32_t>(OB::kMaxNumOrders)) {
        // Same cap live traffic gets - a log longer than the arena allows
        // for a symbol can't be replayed past that point. No snapshot/
        // compaction exists yet (wal.h's known limitation) to avoid this.
        fprintf(stderr,
                "replay: symbol %d would exceed kMaxNumOrders, stopping\n",
                symIdx);
        return false;
      }
      ++gOrdersSubmitted[symIdx];
      const t_orderid id = exch.submit(symbolIds[symIdx], entry.order);
      gOrderOwner[id] = -1;  // no live session owns a recovered order
    } else {
      exch.cancel(symbolIds[symIdx], entry.orderid);
      gOrderOwner.erase(entry.orderid);
    }
    ++replayed;
    return true;
  });
  fprintf(stderr,
          "replay: %lld command(s) from prior run%s\n",
          replayed,
          ok ? "" : " (stopped early, see above)");
  return ok;
}

}  // namespace


// Free function order_book.cpp calls directly (engine.h's declaration,
// same pattern as bench_sharded.cpp/bench_pipeline.cpp). Only ever pushes
// to gOutbound - see the struct comment above for why it can't send()
// directly from here.
void execution(t_execution exec) {
  ExecReport rep;
  std::memcpy(&rep.fd, exec.trader.data(), 4);
  std::memcpy(rep.symbol, exec.symbol.data(), 4);
  rep.side = exec.side;
  rep.price = exec.price;
  rep.size = exec.size;
  while (!gOutbound.push(rep)) cputopo::spin_pause();
}


int main(int argc, char** argv) {
  const int port = argc > 1 ? atoi(argv[1]) : 9000;
  const char* walPath = argc > 2 ? argv[2] : "gateway.wal";

  const char* syncEnv = getenv("QC_WAL_SYNC");
  gWalSync = (syncEnv == nullptr) || (atoi(syncEnv) != 0);

  signal(SIGINT, onSignal);
  signal(SIGTERM, onSignal);
  signal(SIGPIPE, SIG_IGN);

  if (!gWal.open(walPath, kWalPreallocateBytes)) {
    fprintf(stderr, "failed to open WAL at %s: %s\n", walPath, strerror(errno));
    return 1;
  }

  // Self-trade prevention: `entry.order.trader` carries the session's fd
  // (see handleNewOrder() above), so "same trader" here means exactly
  // "same TCP session" - the intended definition. Opt-in, off by default
  // for every other caller (test.cpp, score.cpp, every bench_*), see
  // OrderBook::setSelfTradeCheck()'s comment.
  OB::OrderBook::setSelfTradeCheck(
      [](const Field& a, const Field& b) { return a == b; });

  OB::ShardedExchange exch(1);
  uint32_t symbolIds[kNumSymbols];
  for (int i = 0; i < kNumSymbols; ++i) {
    symbolIds[i] = exch.registerSymbolOnShard(makeSymbolField(kSymbols[i]), 0);
  }

  // Preload-then-start, same as bench_sharded.cpp's matching-only mode:
  // replay populates the lane(s) before any worker is running to drain
  // them, then start()+drain() processes the whole backlog before the
  // gateway accepts a single new connection.
  if (!replayWal(exch, symbolIds)) {
    fprintf(stderr, "WAL replay failed, refusing to start\n");
    return 1;
  }
  exch.start();
  exch.drain();

  const int listenFd = socket(AF_INET, SOCK_STREAM, 0);
  const int one = 1;
  setsockopt(listenFd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_ANY);
  addr.sin_port = htons(static_cast<uint16_t>(port));
  if (bind(listenFd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
    fprintf(stderr, "bind failed on port %d: %s\n", port, strerror(errno));
    return 1;
  }
  listen(listenFd, 128);
  fcntl(listenFd, F_SETFL, O_NONBLOCK);

  gEpollFd = epoll_create1(0);
  epoll_event listenEv{};
  listenEv.events = EPOLLIN;
  listenEv.data.fd = listenFd;
  epoll_ctl(gEpollFd, EPOLL_CTL_ADD, listenFd, &listenEv);

  printf(
      "gateway listening on port %d, symbols: AAPL MSFT GOOG AMZN, wal=%s "
      "sync=%d\n",
      port,
      walPath,
      gWalSync ? 1 : 0);
  fflush(stdout);

  epoll_event events[kMaxEvents];
  while (!gStop.load(std::memory_order_relaxed)) {
    const int n = epoll_wait(gEpollFd, events, kMaxEvents, kEpollTimeoutMs);
    for (int i = 0; i < n; ++i) {
      const int fd = events[i].data.fd;
      if (fd == listenFd) {
        for (;;) {
          const int clientFd = accept(listenFd, nullptr, nullptr);
          if (clientFd < 0) break;
          fcntl(clientFd, F_SETFL, O_NONBLOCK);
          setsockopt(clientFd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
          epoll_event clientEv{};
          clientEv.events = EPOLLIN;
          clientEv.data.fd = clientFd;
          epoll_ctl(gEpollFd, EPOLL_CTL_ADD, clientFd, &clientEv);
          Session s;
          s.fd = clientFd;
          gSessions.emplace(clientFd, std::move(s));
        }
        continue;
      }
      if (events[i].events & (EPOLLHUP | EPOLLERR)) {
        closeSession(exch, fd);
        continue;
      }
      if (events[i].events & EPOLLIN) handleReadable(exch, fd, symbolIds);
      if (events[i].events & EPOLLOUT) {
        auto it = gSessions.find(fd);
        if (it != gSessions.end()) queueAndFlush(it->second, nullptr, 0);
      }
    }
    commitPending(exch);
    drainExecutions();
  }

  printf("shutting down: %zu open session(s)\n", gSessions.size());
  std::vector<int> fds;
  fds.reserve(gSessions.size());
  for (const auto& [fd, s] : gSessions) fds.push_back(fd);
  for (int fd : fds) closeSession(exch, fd);
  close(listenFd);
  close(gEpollFd);
  exch.stop();
  return 0;
}
