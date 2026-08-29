// Same minimal order-entry server as io_bench_epoll.cpp (same wire
// protocol, no WAL/risk-checks/matching), io_uring instead of epoll.
// Isolates the network I/O layer's cost, not the whole gateway - see
// io_bench_epoll.cpp's header comment for why this is a separate,
// synthetic comparator rather than a change to the real gateway.cpp.
//
// Batches every SQE prepped while draining a completion batch into 1
// io_uring_submit() call at the end of the loop iteration, not 1 syscall
// per recv/send/accept the way epoll+recv()/send() does. That batching is
// io_uring's actual value proposition for this workload shape (many small
// messages, many connections); everything else here is bookkeeping.
//
// Drive with the existing gateway/load_bench.cpp client, unmodified:
//   ./build/io_bench_uring <port>
//   ./build/bench_gateway_load <port> <connections> <duration>

#include <arpa/inet.h>
#include <liburing.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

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
constexpr size_t kRecvBufSize = 4096;

enum class Op : uint32_t { kAccept, kRecv, kSend };

// user_data packs (op, fd): fd is always < 2^31, safe in the low 32 bits.
uint64_t packUserData(Op op, int fd) {
  return (static_cast<uint64_t>(op) << 32) | static_cast<uint32_t>(fd);
}
Op unpackOp(uint64_t ud) { return static_cast<Op>(ud >> 32); }
int unpackFd(uint64_t ud) { return static_cast<int>(ud & 0xffffffffu); }

struct Session {
  int fd = -1;
  std::vector<uint8_t> recvBuf{std::vector<uint8_t>(kRecvBufSize)};
  std::vector<uint8_t> parseBuf;  // reassembled frames, spans recv() calls
  std::vector<uint8_t> sendBuf;   // owns memory until the send SQE completes
};

std::unordered_map<int, std::unique_ptr<Session>> gSessions;
io_uring gRing;
uint64_t gNextOrderId = 1;
int gListenFd = -1;

void prepAccept() {
  io_uring_sqe* sqe = io_uring_get_sqe(&gRing);
  io_uring_prep_accept(sqe, gListenFd, nullptr, nullptr, 0);
  io_uring_sqe_set_data64(sqe, packUserData(Op::kAccept, gListenFd));
}

void prepRecv(Session& s) {
  io_uring_sqe* sqe = io_uring_get_sqe(&gRing);
  io_uring_prep_recv(sqe, s.fd, s.recvBuf.data(), s.recvBuf.size(), 0);
  io_uring_sqe_set_data64(sqe, packUserData(Op::kRecv, s.fd));
}

void prepSend(Session& s) {
  io_uring_sqe* sqe = io_uring_get_sqe(&gRing);
  io_uring_prep_send(
      sqe, s.fd, s.sendBuf.data(), s.sendBuf.size(), MSG_NOSIGNAL);
  io_uring_sqe_set_data64(sqe, packUserData(Op::kSend, s.fd));
}

void closeSession(int fd) {
  auto it = gSessions.find(fd);
  if (it == gSessions.end()) return;
  close(fd);
  gSessions.erase(it);
}

void handleAcceptCompletion(int res) {
  prepAccept();  // rearm immediately, same as epoll's accept-in-a-loop
  if (res < 0) return;
  const int clientFd = res;
  const int one = 1;
  setsockopt(clientFd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
  auto session = std::make_unique<Session>();
  session->fd = clientFd;
  prepRecv(*session);
  gSessions.emplace(clientFd, std::move(session));
}

void handleRecvCompletion(int fd, int res) {
  auto it = gSessions.find(fd);
  if (it == gSessions.end()) return;
  Session& s = *it->second;
  if (res <= 0) {
    closeSession(fd);
    return;
  }

  s.parseBuf.insert(
      s.parseBuf.end(), s.recvBuf.begin(), s.recvBuf.begin() + res);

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
    s.sendBuf =
        std::move(acks);  // owns the memory until the send SQE completes
    prepSend(s);
  }
  prepRecv(s);  // rearm for the next read regardless
}

void handleSendCompletion(int fd, int res) {
  auto it = gSessions.find(fd);
  if (it == gSessions.end()) return;
  if (res < 0) {
    closeSession(fd);
    return;
  }
  // Partial-write handling intentionally not built: acks here are a few
  // hundred bytes at most, TCP_NODELAY, no observed partial sends in
  // testing. A real caller would need to resubmit the remainder.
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

  prepAccept();
  io_uring_submit(&gRing);

  printf("io_bench_uring listening on port %d\n", port);
  fflush(stdout);

  for (;;) {
    io_uring_cqe* cqe = nullptr;
    if (io_uring_wait_cqe(&gRing, &cqe) != 0) continue;

    unsigned processed = 0;
    io_uring_cqe* batch[256];
    unsigned count = io_uring_peek_batch_cqe(&gRing, batch, 256);
    if (count == 0) {
      // wait_cqe above guarantees at least 1 is ready; peek_batch missing
      // it just means it hasn't been indexed yet, handle it directly.
      batch[0] = cqe;
      count = 1;
    }
    for (unsigned i = 0; i < count; ++i) {
      io_uring_cqe* c = batch[i];
      const uint64_t ud = io_uring_cqe_get_data64(c);
      const Op op = unpackOp(ud);
      const int fd = unpackFd(ud);
      const int res = c->res;
      if (op == Op::kAccept)
        handleAcceptCompletion(res);
      else if (op == Op::kRecv)
        handleRecvCompletion(fd, res);
      else if (op == Op::kSend)
        handleSendCompletion(fd, res);
      ++processed;
    }
    io_uring_cq_advance(&gRing, processed);

    // 1 syscall flushes every SQE prepped while draining this whole
    // completion batch (rearmed recvs, queued sends, rearmed accept) -
    // the actual point of this comparator, see the header comment above.
    io_uring_submit(&gRing);
  }
}
