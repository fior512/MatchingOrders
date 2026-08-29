// Same minimal order-entry server as io_bench_uring.cpp, multishot
// accept + multishot recv instead of single-shot. 1 armed accept and 1
// armed recv per connection produce many completions each, no rearm SQE
// between them - the real "edge of the library" step named as remaining
// headroom after the single-shot version tied or lost to epoll. See
// PERFORMANCE.md's io_uring section.
//
// Multishot recv needs kernel-provided buffers (a buf_ring): the app
// can't supply 1 buffer per op up front since it doesn't know how many
// completions 1 armed recv will produce. Each completion carries a
// buffer id (cqe flags >> IORING_CQE_BUFFER_SHIFT); the app must return
// the buffer to the ring after reading it, or the pool runs dry.
//
// Drive with the existing gateway/load_bench.cpp client, unmodified:
//   ./build/io_bench_uring_multishot <port>
//   ./build/bench_gateway_load <port> <connections> <duration>

#include <arpa/inet.h>
#include <liburing.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <unordered_map>
#include <vector>

#include "gateway_wire.h"

namespace {

constexpr unsigned kQueueDepth = 4096;
constexpr unsigned kNumBufs = 4096;  // provided-buffer pool size
constexpr unsigned kBufSize = 4096;  // per-buffer capacity
constexpr int kBufGroupId = 1;

enum class Op : uint32_t { kAccept, kRecv, kSend };

uint64_t packUserData(Op op, int fd) {
  return (static_cast<uint64_t>(op) << 32) | static_cast<uint32_t>(fd);
}
Op unpackOp(uint64_t ud) { return static_cast<Op>(ud >> 32); }
int unpackFd(uint64_t ud) { return static_cast<int>(ud & 0xffffffffu); }

struct Session {
  int fd = -1;
  std::vector<uint8_t> parseBuf;  // reassembled frames, spans recv() calls
  // Queue, not a single buffer: multishot recv can produce several
  // completions for the same fd within 1 batch, each wanting to send an
  // ack, before the previous send SQE has completed. A single overwritable
  // buffer here was the actual bug (use-after-free on the in-flight send's
  // pointer once the next recv reassigned it) - caught via debug logging,
  // not assumed.
  std::vector<std::vector<uint8_t>> sendQueue;
  bool sendInFlight = false;
};

std::unordered_map<int, std::unique_ptr<Session>> gSessions;
io_uring gRing;
io_uring_buf_ring* gBufRing = nullptr;
std::vector<uint8_t> gBufPool;  // kNumBufs * kBufSize, contiguous
uint64_t gNextOrderId = 1;
int gListenFd = -1;

uint8_t* bufAt(unsigned bid) {
  return gBufPool.data() + static_cast<size_t>(bid) * kBufSize;
}

// Hands 1 buffer back to the kernel-visible ring, for reuse by a future
// multishot recv completion. bufId comes from a just-consumed CQE.
void returnBuffer(unsigned bufId) {
  io_uring_buf_ring_add(gBufRing,
                        bufAt(bufId),
                        kBufSize,
                        static_cast<unsigned short>(bufId),
                        io_uring_buf_ring_mask(kNumBufs),
                        0);
  io_uring_buf_ring_advance(gBufRing, 1);
}

void prepMultishotAccept() {
  io_uring_sqe* sqe = io_uring_get_sqe(&gRing);
  io_uring_prep_multishot_accept(sqe, gListenFd, nullptr, nullptr, 0);
  io_uring_sqe_set_data64(sqe, packUserData(Op::kAccept, gListenFd));
}

void prepMultishotRecv(int fd) {
  io_uring_sqe* sqe = io_uring_get_sqe(&gRing);
  // buf/len NULL/0: the kernel supplies the buffer from gBufRing per
  // completion, not the caller up front - that's the whole point of a
  // provided-buffer ring under multishot.
  io_uring_prep_recv_multishot(sqe, fd, nullptr, 0, 0);
  sqe->flags |= IOSQE_BUFFER_SELECT;
  sqe->buf_group = kBufGroupId;
  io_uring_sqe_set_data64(sqe, packUserData(Op::kRecv, fd));
}

// Sends the front of the queue, if nothing is already in flight for this
// session. Call after pushing new acks and after a send completes.
void kickSendQueue(Session& s) {
  if (s.sendInFlight || s.sendQueue.empty()) return;
  io_uring_sqe* sqe = io_uring_get_sqe(&gRing);
  const std::vector<uint8_t>& front = s.sendQueue.front();
  io_uring_prep_send(sqe, s.fd, front.data(), front.size(), MSG_NOSIGNAL);
  io_uring_sqe_set_data64(sqe, packUserData(Op::kSend, s.fd));
  s.sendInFlight = true;
}

void closeSession(int fd) {
  auto it = gSessions.find(fd);
  if (it == gSessions.end()) return;
  close(fd);
  gSessions.erase(it);
}

// res >= 0: new client fd. IORING_CQE_F_MORE unset means the multishot
// accept itself terminated (error) and needs a fresh one armed.
void handleAcceptCompletion(int res, bool more) {
  if (!more) prepMultishotAccept();
  if (res < 0) return;
  const int clientFd = res;
  const int one = 1;
  setsockopt(clientFd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
  auto session = std::make_unique<Session>();
  session->fd = clientFd;
  prepMultishotRecv(clientFd);
  gSessions.emplace(clientFd, std::move(session));
}

// res: bytes received (or <= 0 on close/error). bufId/hasBuf: which
// provided buffer holds the data, if any. more: another completion is
// coming on this same armed recv without a rearm; if false, this recv
// multishot has terminated and must be rearmed to keep reading.
void handleRecvCompletion(
    int fd, int res, unsigned bufId, bool hasBuf, bool more) {
  auto it = gSessions.find(fd);
  if (it == gSessions.end()) {
    if (hasBuf) returnBuffer(bufId);
    return;
  }
  Session& s = *it->second;

  if (res <= 0) {
    if (hasBuf) returnBuffer(bufId);
    closeSession(fd);
    return;
  }

  s.parseBuf.insert(s.parseBuf.end(), bufAt(bufId), bufAt(bufId) + res);
  returnBuffer(bufId);  // data copied out already, buffer free for reuse

  std::vector<uint8_t> acks;
  size_t pos = 0;
  while (s.parseBuf.size() - pos >= 2) {
    const uint16_t len = gw::get_u16(s.parseBuf.data() + pos);
    if (s.parseBuf.size() - pos < 2u + len) break;
    const uint8_t* body = s.parseBuf.data() + pos + 2;
    if (body[0] == gw::kNewOrder) {
      const gw::NewOrderMsg m = gw::decode_new_order(body);
      uint8_t ack[gw::kAckLen + 2];
      gw::encode_ack(ack, {m.clientOrderId, gNextOrderId++});
      acks.insert(acks.end(), ack, ack + sizeof(ack));
    }
    pos += 2 + len;
  }
  if (pos > 0)
    s.parseBuf.erase(s.parseBuf.begin(),
                     s.parseBuf.begin() + static_cast<long>(pos));

  if (!acks.empty()) {
    s.sendQueue.push_back(std::move(acks));
    kickSendQueue(s);
  }
  if (!more) prepMultishotRecv(fd);  // this armed recv ran out, rearm
}

void handleSendCompletion(int fd, int res) {
  auto it = gSessions.find(fd);
  if (it == gSessions.end()) return;
  Session& s = *it->second;
  if (res < 0) {
    closeSession(fd);
    return;
  }
  // Partial-write handling intentionally not built, same as
  // io_bench_uring.cpp: acks are small, TCP_NODELAY, no partial sends
  // observed in testing.
  s.sendInFlight = false;
  s.sendQueue.erase(s.sendQueue.begin());  // the just-completed front
  kickSendQueue(s);                        // start the next queued send, if any
}

}  // namespace


int main(int argc, char** argv) {
  const int port = argc > 1 ? atoi(argv[1]) : 9000;

  gListenFd = socket(AF_INET, SOCK_STREAM, 0);
  const int one = 1;
  setsockopt(gListenFd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_ANY);
  addr.sin_port = htons(static_cast<uint16_t>(port));
  if (bind(gListenFd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
    fprintf(stderr, "bind failed: %s\n", strerror(errno));
    return 1;
  }
  listen(gListenFd, 128);

  if (io_uring_queue_init(kQueueDepth, &gRing, 0) != 0) {
    fprintf(stderr, "io_uring_queue_init failed\n");
    return 1;
  }

  gBufPool.resize(static_cast<size_t>(kNumBufs) * kBufSize);
  int bufRingErr = 0;
  gBufRing =
      io_uring_setup_buf_ring(&gRing, kNumBufs, kBufGroupId, 0, &bufRingErr);
  if (gBufRing == nullptr) {
    fprintf(
        stderr, "io_uring_setup_buf_ring failed: %s\n", strerror(-bufRingErr));
    return 1;
  }
  const int mask = io_uring_buf_ring_mask(kNumBufs);
  for (unsigned i = 0; i < kNumBufs; ++i) {
    io_uring_buf_ring_add(gBufRing,
                          bufAt(i),
                          kBufSize,
                          static_cast<unsigned short>(i),
                          mask,
                          static_cast<int>(i));
  }
  io_uring_buf_ring_advance(gBufRing, static_cast<int>(kNumBufs));

  prepMultishotAccept();
  io_uring_submit(&gRing);

  printf("io_bench_uring_multishot listening on port %d\n", port);
  fflush(stdout);

  for (;;) {
    io_uring_cqe* cqe = nullptr;
    if (io_uring_wait_cqe(&gRing, &cqe) != 0) continue;

    io_uring_cqe* batch[256];
    unsigned count = io_uring_peek_batch_cqe(&gRing, batch, 256);
    if (count == 0) {
      batch[0] = cqe;
      count = 1;
    }

    for (unsigned i = 0; i < count; ++i) {
      io_uring_cqe* c = batch[i];
      const uint64_t ud = io_uring_cqe_get_data64(c);
      const Op op = unpackOp(ud);
      const int fd = unpackFd(ud);
      const int res = c->res;
      const bool more = (c->flags & IORING_CQE_F_MORE) != 0;
      const bool hasBuf = (c->flags & IORING_CQE_F_BUFFER) != 0;
      const unsigned bufId = hasBuf ? (c->flags >> IORING_CQE_BUFFER_SHIFT) : 0;

      if (op == Op::kAccept)
        handleAcceptCompletion(res, more);
      else if (op == Op::kRecv)
        handleRecvCompletion(fd, res, bufId, hasBuf, more);
      else if (op == Op::kSend)
        handleSendCompletion(fd, res);
    }
    io_uring_cq_advance(&gRing, count);
    io_uring_submit(&gRing);
  }
}
