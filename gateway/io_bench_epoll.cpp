// Minimal order-entry server, epoll, isolating just the network I/O
// layer's cost. Same wire protocol as gateway.cpp (gateway_wire.h), but
// no WAL, no risk checks, no matching engine: every New Order gets an
// immediate Ack with a fake incrementing exchangeOrderId. This is
// deliberately NOT gateway.cpp's real behavior - the point is comparing
// epoll vs io_uring (see io_bench_uring.cpp) on an equal, minimal
// workload, not measuring the real gateway's number again (that's
// bench_gateway_load.cpp against the real gateway, see PERFORMANCE.md).
//
// Drive with the existing gateway/load_bench.cpp client, unmodified:
//   ./build/io_bench_epoll <port>
//   ./build/bench_gateway_load <port> <connections> <duration>

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <unordered_map>
#include <vector>

#include "gateway_wire.h"

namespace {

constexpr int kMaxEvents = 64;

struct Session {
  int fd = -1;
  std::vector<uint8_t> recvBuf;
  size_t recvPos = 0;
};

std::unordered_map<int, Session> gSessions;
int gEpollFd = -1;
uint64_t gNextOrderId = 1;

void closeSession(int fd) {
  auto it = gSessions.find(fd);
  if (it == gSessions.end()) return;
  epoll_ctl(gEpollFd, EPOLL_CTL_DEL, fd, nullptr);
  close(fd);
  gSessions.erase(it);
}

void handleReadable(int fd) {
  auto it = gSessions.find(fd);
  if (it == gSessions.end()) return;
  Session& s = it->second;

  uint8_t buf[4096];
  for (;;) {
    const ssize_t got = recv(fd, buf, sizeof(buf), 0);
    if (got > 0) {
      s.recvBuf.insert(s.recvBuf.end(), buf, buf + got);
      if (got < static_cast<ssize_t>(sizeof(buf))) break;
      continue;
    }
    if (got == 0) {
      closeSession(fd);
      return;
    }
    if (errno == EAGAIN || errno == EWOULDBLOCK) break;
    closeSession(fd);
    return;
  }

  std::vector<uint8_t> out;
  while (s.recvBuf.size() - s.recvPos >= 2) {
    const uint16_t len = gw::get_u16(s.recvBuf.data() + s.recvPos);
    if (s.recvBuf.size() - s.recvPos < 2u + len) break;
    const uint8_t* body = s.recvBuf.data() + s.recvPos + 2;
    if (body[0] == gw::kNewOrder) {
      const gw::NewOrderMsg m = gw::decode_new_order(body);
      uint8_t ack[gw::kAckLen + 2];
      gw::encode_ack(ack, {m.clientOrderId, gNextOrderId++});
      out.insert(out.end(), ack, ack + sizeof(ack));
    }
    s.recvPos += 2 + len;
  }
  if (s.recvPos > 0) {
    s.recvBuf.erase(s.recvBuf.begin(),
                    s.recvBuf.begin() + static_cast<long>(s.recvPos));
    s.recvPos = 0;
  }
  if (!out.empty()) send(fd, out.data(), out.size(), MSG_NOSIGNAL);
}

}  // namespace


int main(int argc, char** argv) {
  const int port = argc > 1 ? atoi(argv[1]) : 9000;

  const int listenFd = socket(AF_INET, SOCK_STREAM, 0);
  const int one = 1;
  setsockopt(listenFd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_ANY);
  addr.sin_port = htons(static_cast<uint16_t>(port));
  if (bind(listenFd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
    fprintf(stderr, "bind failed: %s\n", strerror(errno));
    return 1;
  }
  listen(listenFd, 128);
  fcntl(listenFd, F_SETFL, O_NONBLOCK);

  gEpollFd = epoll_create1(0);
  epoll_event listenEv{};
  listenEv.events = EPOLLIN;
  listenEv.data.fd = listenFd;
  epoll_ctl(gEpollFd, EPOLL_CTL_ADD, listenFd, &listenEv);

  printf("io_bench_epoll listening on port %d\n", port);
  fflush(stdout);

  epoll_event events[kMaxEvents];
  for (;;) {
    const int n = epoll_wait(gEpollFd, events, kMaxEvents, -1);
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
        closeSession(fd);
        continue;
      }
      if (events[i].events & EPOLLIN) handleReadable(fd);
    }
  }
}
