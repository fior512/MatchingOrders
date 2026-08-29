// Only long-running process in the repo: starts, stays up, survives a crash.
//
// Single gateway thread multiplexes all client sockets into shard.h's 1 lane:
// 2 producers on 1 lane corrupts state, so N connections must fund into 1 thread.
//
// Not a throughput benchmark (bench_pipeline.cpp owns that number): a real
// execution() callback keeps the exec-report path in the hot loop LTO deletes elsewhere.
//
// Durability: commands staged, committed once per epoll iteration (1 write + 1
// fdatasync per batch). Ack and the actual submit/cancel both wait for that commit,
// or a pre-crash match could be acked then vanish on replay.
// QC_WAL_SYNC=0 skips fdatasync, to measure durability's own cost.
//
// Pre-trade risk checks in handleNewOrder(), before staging: a rejected order
// never enters the WAL.
//   - price collar: reject if price is off by kPriceCollarPct from last trade.
//     gLastTradePrice written only in drainExecutions() (gateway thread).
//   - position limit: gross RESTING exposure per symbol. Approximation: fills
//     can't be correlated to their order (t_execution has no order id), so a
//     partial fill still counts at full size until cancelled. Safe direction only.
//   - self-trade prevention: OrderBook::setSelfTradeCheck() hook, cancels the
//     resting order instead of matching. No notify path for that session (same
//     no-order-id gap as position limit).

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

// fixed, not configurable: no risk-config system here
constexpr int kPriceCollarPct = 10;  // reject a limit >10% from last trade
constexpr uint32_t kMaxOrderSize = 100000;   // shares/units per order
constexpr uint64_t kMaxNotional = 10000000;  // price(2dp) * size, per order
constexpr int64_t kPositionLimit =
    500000;  // gross resting exposure, per session per symbol

std::atomic<bool> gStop{false};
void onSignal(int) { gStop.store(true, std::memory_order_relaxed); }

// shard thread -> gateway thread handoff: send() on the matching thread
// would stall matching on network backpressure
struct ExecReport {
  int fd = 0;
  char symbol[4] = {0, 0, 0, 0};
  uint8_t side = 0;
  uint16_t price = 0;
  uint32_t size = 0;
};
// 65536, was 4096: matching thread outran gateway's drain cadence,
// filled a 4096 queue in bursts, 22.7% of syscall time in sched_yield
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
  // lets a disconnect cancel all live orders instead of leaking arena slots
  std::vector<OpenOrder> openOrders;
  int64_t restingExposure[kNumSymbols] = {0};  // signed by side, + = net buy
};

std::unordered_map<int, Session> gSessions;
std::unordered_map<uint64_t, int> gOrderOwner;  // exchangeOrderId -> owning fd
uint32_t gOrdersSubmitted[kNumSymbols] = {0};
// price-collar state, written only in drainExecutions() (gateway thread)
uint16_t gLastTradePrice[kNumSymbols] = {0};

wal::Wal gWal;
bool gWalSync = true;

// fd == -1 means notify nobody (used by closeSession cleanup)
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

// appends to sendBuf first so a slow client backs up in memory, never loses a message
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

// only place submit()/cancel() get called for live traffic: matching
// advances only once a batch is logged and synced, never before
void commitPending(OB::ShardedExchange& exch) {
  if (gPending.empty()) return;

  std::vector<wal::Entry> entries;
  entries.reserve(gPending.size());
  for (const PendingOp& op : gPending) entries.push_back(op.entry);

  if (!gWal.commit(entries, gWalSync)) {
    // log full or write failed: nothing in this batch is durable, tell every caller no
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

  // 1 drain per WAL commit, not per socket read: commit time is the natural flush point
  exch.drain();
}

// goes through stage+commit, not direct exch.cancel(): a crash right after
// disconnect could otherwise resurrect an order the client believes gone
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
  commitPending(exch);  // out-of-cycle: don't leave disconnect cancels pending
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
    // integer math, no float on the accept path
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
    // arena has no bounds check by design, unchecked growth corrupts adjacent members.
    // checked here (not at commit) so 2 Adds in 1 batch each see the reservation
    gw::encode_reject(out, {m.clientOrderId, gw::RejectReason::kArenaFull});
    queueAndFlush(s, out, gw::kRejectLen + 2);
    return;
  }
  ++gOrdersSubmitted[symIdx];
  // same reasoning as gOrdersSubmitted above: 2 Adds in 1 batch must each see the other's exposure
  s.restingExposure[symIdx] += m.side == 0 ? static_cast<int64_t>(m.size)
                                           : -static_cast<int64_t>(m.size);

  wal::Entry entry;
  entry.type = wal::EntryType::kAdd;
  entry.symbolId = symbolIds[symIdx];
  entry.order.symbol = makeSymbolField(kSymbols[symIdx]);
  entry.order.side = m.side;
  entry.order.price = m.price;
  entry.order.size = m.size;
  // fd doubles as routing tag: execution() decodes it to find which socket a fill belongs to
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
    // engine's cancel() has no ownership concept, gateway is the enforcement boundary
    gw::encode_cancel_reject(out,
                             {exchangeOrderId, gw::RejectReason::kNotOwner});
    queueAndFlush(s, out, gw::kCancelRejectLen + 2);
    return;
  }
  uint32_t symbolId = 0;
  for (auto it = s.openOrders.begin(); it != s.openOrders.end(); ++it) {
    if (it->exchangeOrderId == exchangeOrderId) {
      symbolId = it->symbolId;
      // reverses handleNewOrder's reservation. approximation: a partial fill
      // means true resting size < size, reversing full amount stays conservative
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
  // no exch.drain() here: staged ops only submit/cancel/match at commitPending()
}

void drainExecutions() {
  ExecReport rep;
  int drained = 0;
  while (drained < kMaxDrainPerLoop && gOutbound.pop(rep)) {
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

// matching is deterministic (fixed arena, monotonic curOrderID_, FIFO per
// level, no clock/RNG), so replay rebuilds the identical book
bool replayWal(OB::ShardedExchange& exch,
               const uint32_t symbolIds[kNumSymbols]) {
  if (!gWal.hasExisting()) return true;
  long long replayed = 0;
  const bool ok = gWal.replay([&](const wal::Entry& entry) {
    // symbolId is already exch-assigned (kSymbols order is fixed), no translation needed
    const int symIdx = static_cast<int>(entry.symbolId);
    if (symIdx < 0 || symIdx >= kNumSymbols) return false;
    if (entry.type == wal::EntryType::kAdd) {
      if (gOrdersSubmitted[symIdx] >=
          static_cast<uint32_t>(OB::kMaxNumOrders)) {
        // same cap live traffic gets, no snapshot/compaction exists yet
        fprintf(stderr,
                "replay: symbol %d would exceed kMaxNumOrders, stopping\n",
                symIdx);
        return false;
      }
      ++gOrdersSubmitted[symIdx];
      const t_orderid id = exch.submit(symbolIds[symIdx], entry.order);
      gOrderOwner[id] = -1;  // no live session owns it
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


// called directly by order_book.cpp (engine.h declaration). only pushes to
// gOutbound, see ExecReport comment for why it can't send() from here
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

  // trader field carries session fd, so "same trader" means "same TCP session"
  OB::OrderBook::setSelfTradeCheck(
      [](const Field& a, const Field& b) { return a == b; });

  OB::ShardedExchange exch(1);
  uint32_t symbolIds[kNumSymbols];
  for (int i = 0; i < kNumSymbols; ++i) {
    symbolIds[i] = exch.registerSymbolOnShard(makeSymbolField(kSymbols[i]), 0);
  }

  // preload-then-start: replay fills the lane before any worker drains it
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
