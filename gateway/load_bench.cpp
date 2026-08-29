// Sustained-load client for gateway.cpp - the harness item 10/14 didn't
// have: gateway_smoketest.cpp is a fixed 8-step correctness sequence, not
// a throughput measurement. This drives N real TCP connections against a
// running gateway at max rate for a fixed duration and reports
// accepted/rejected/filled counts, orders/s, and New Order -> Ack latency
// percentiles (p50/p90/p99/p99.9/p99.99, same convention as score.cpp) -
// throughput alone hides tail latency, which is what actually matters for
// a real order-entry path under load.
//
// Usage: start `gateway <port> <walpath>` first, then
//   bench_gateway_load <port> [numConnections] [durationSec]
//
// Per connection: 1 writer thread sending New Orders, 1 reader thread
// draining responses and tallying by type. Alternating buy/sell at a
// fixed price per connection keeps net resting exposure near 0
// (position-limit check never trips) and crosses immediately (so most
// orders generate a real execution report, not just an Ack).
//
// Windowed, not fire-and-forget: the writer caps in-flight orders
// (sent-minus-acked) at kWindow per connection. An earlier unwindowed
// version sent 1.9M frames in 10s against ~44K acks/s of actual gateway
// capacity - the backlog that built up made the gateway unresponsive to
// SIGINT for 10+ seconds after the client disconnected (see
// PERFORMANCE.md's live-benchmark section). A real load generator paces
// itself; this one now does too, so the number it reports reflects
// steady-state throughput, not an unbounded queue racing the gateway.

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <thread>
#include <vector>

#include "gateway_wire.h"

namespace {

constexpr const char* kSymbols[] = {"AAPL", "MSFT", "GOOG", "AMZN"};

constexpr int kWindow =
    64;  // max in-flight (sent, not yet acked/rejected) orders per connection

std::atomic<bool> gStop{false};
std::atomic<long long> gSent{0};
std::atomic<long long> gAcks{0};
std::atomic<long long> gRejects{0};
std::atomic<long long> gExecutions{0};
std::atomic<long long> gCancelAcks{0};

// New Order -> Ack latency, all connections pooled. Each connection
// appends only its own thread-local samples, 1 lock per connection at
// join time, not per order - the hot send/recv path stays lock-free.
std::mutex gLatencyMutex;
std::vector<int64_t> gLatenciesNs;

int connectLoopback(int port) {
  const int fd = socket(AF_INET, SOCK_STREAM, 0);
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = htons(static_cast<uint16_t>(port));
  if (connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
    perror("connect");
    exit(1);
  }
  const int one = 1;
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
  return fd;
}

using Clock = std::chrono::steady_clock;

// sendTs[clientOrderId % kWindow]: safe to reuse a slot without locking.
// Acks for 1 connection arrive FIFO (the gateway stages/commits/acks a
// session's own commands in the order it read them off that session's
// TCP stream), and the writer never has more than kWindow orders
// in-flight, so order N's slot can only be reused for order N+kWindow
// once inFlight has room again - which given FIFO acking means order N
// itself has already been acked and its slot already read.
void writerThread(int fd,
                  int connIdx,
                  std::atomic<int>* inFlight,
                  Clock::time_point* sendTs) {
  const char* symbol = kSymbols[connIdx % 4];
  uint32_t clientOrderId = 0;
  uint8_t out[gw::kNewOrderLen + 2];
  while (!gStop.load(std::memory_order_relaxed)) {
    if (inFlight->load(std::memory_order_relaxed) >= kWindow) {
      std::this_thread::yield();
      continue;
    }
    gw::NewOrderMsg m;
    std::memcpy(m.symbol, symbol, 4);
    m.side = static_cast<uint8_t>(clientOrderId %
                                  2);  // alternate: net exposure stays ~0
    m.price = 100;                     // fixed: stays within price collar
    m.size = 5;                        // small, fixed: under every cap
    m.clientOrderId = ++clientOrderId;
    gw::encode_new_order(out, m);
    sendTs[m.clientOrderId % kWindow] = Clock::now();
    const ssize_t n = send(fd, out, sizeof(out), 0);
    if (n <= 0) break;
    inFlight->fetch_add(1, std::memory_order_relaxed);
    gSent.fetch_add(1, std::memory_order_relaxed);
  }
}

void readerThread(int fd,
                  std::atomic<int>* inFlight,
                  const Clock::time_point* sendTs) {
  uint8_t buf[65536];
  size_t have = 0;
  std::vector<int64_t> latenciesNs;
  while (!gStop.load(std::memory_order_relaxed)) {
    const ssize_t n = recv(fd, buf + have, sizeof(buf) - have, 0);
    if (n <= 0) {
      if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) continue;
      break;
    }
    have += static_cast<size_t>(n);
    size_t pos = 0;
    while (have - pos >= 2) {
      const uint16_t len = gw::get_u16(buf + pos);
      if (have - pos < 2u + len) break;
      const uint8_t type = buf[pos + 2];
      if (type == gw::kAck) {
        const gw::AckMsg ack = gw::decode_ack(buf + pos + 2);
        const auto elapsed = Clock::now() - sendTs[ack.clientOrderId % kWindow];
        latenciesNs.push_back(
            std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed)
                .count());
        gAcks.fetch_add(1, std::memory_order_relaxed);
        inFlight->fetch_sub(1, std::memory_order_relaxed);
      } else if (type == gw::kReject) {
        gRejects.fetch_add(1, std::memory_order_relaxed);
        inFlight->fetch_sub(1, std::memory_order_relaxed);
      } else if (type == gw::kExecution) {
        gExecutions.fetch_add(1, std::memory_order_relaxed);
      } else if (type == gw::kCancelAck) {
        gCancelAcks.fetch_add(1, std::memory_order_relaxed);
      }
      pos += 2 + len;
    }
    if (pos > 0) {
      std::memmove(buf, buf + pos, have - pos);
      have -= pos;
    }
  }
  std::lock_guard<std::mutex> lock(gLatencyMutex);
  gLatenciesNs.insert(
      gLatenciesNs.end(), latenciesNs.begin(), latenciesNs.end());
}

}  // namespace

int main(int argc, char** argv) {
  const int port = argc > 1 ? atoi(argv[1]) : 9000;
  const int numConnections = argc > 2 ? atoi(argv[2]) : 8;
  const int durationSec = argc > 3 ? atoi(argv[3]) : 10;

  printf("gateway load test: %d connections, %ds, port %d\n",
         numConnections,
         durationSec,
         port);

  std::vector<int> fds;
  std::vector<std::thread> threads;
  fds.reserve(static_cast<size_t>(numConnections));
  for (int i = 0; i < numConnections; ++i) fds.push_back(connectLoopback(port));

  std::vector<std::atomic<int>> inFlight(static_cast<size_t>(numConnections));
  // 1 ring per connection, kWindow slots: sized for the in-flight cap,
  // see writerThread's comment on why reuse without locking is safe.
  std::vector<std::vector<Clock::time_point>> sendTs(
      static_cast<size_t>(numConnections),
      std::vector<Clock::time_point>(kWindow));
  const auto t0 = std::chrono::steady_clock::now();
  for (int i = 0; i < numConnections; ++i) {
    threads.emplace_back(readerThread,
                         fds[static_cast<size_t>(i)],
                         &inFlight[static_cast<size_t>(i)],
                         sendTs[static_cast<size_t>(i)].data());
    threads.emplace_back(writerThread,
                         fds[static_cast<size_t>(i)],
                         i,
                         &inFlight[static_cast<size_t>(i)],
                         sendTs[static_cast<size_t>(i)].data());
  }

  std::this_thread::sleep_for(std::chrono::seconds(durationSec));
  gStop.store(true, std::memory_order_relaxed);
  const auto t1 = std::chrono::steady_clock::now();

  for (int fd : fds)
    shutdown(fd, SHUT_RDWR);  // unblocks any thread parked in recv()
  for (std::thread& t : threads) t.join();
  for (int fd : fds) close(fd);

  const double elapsedSec = std::chrono::duration<double>(t1 - t0).count();
  const long long sent = gSent.load();
  const long long acks = gAcks.load();
  const long long rejects = gRejects.load();
  const long long execs = gExecutions.load();
  const long long cancelAcks = gCancelAcks.load();

  printf("\nelapsed: %.2fs\n", elapsedSec);
  printf(
      "sent:       %12lld  (%.2f M orders/s)\n", sent, sent / elapsedSec / 1e6);
  printf(
      "acked:      %12lld  (%.2f M orders/s)\n", acks, acks / elapsedSec / 1e6);
  printf("rejected:   %12lld\n", rejects);
  printf("executions: %12lld\n", execs);
  printf("cancelacks: %12lld\n", cancelAcks);
  if (sent > 0) {
    printf("ack rate:   %.1f%% of sent\n",
           100.0 * static_cast<double>(acks) / static_cast<double>(sent));
  }

  // New Order -> Ack latency, real round trip through the whole wired
  // pipeline: TCP recv, decode, risk checks, WAL commit+fsync, submit,
  // match, ack encode, TCP send. Same percentile set as score.cpp.
  if (!gLatenciesNs.empty()) {
    std::sort(gLatenciesNs.begin(), gLatenciesNs.end());
    const size_t n = gLatenciesNs.size();
    const int64_t p50 = gLatenciesNs[n / 2];
    const int64_t p90 = gLatenciesNs[(n * 90) / 100];
    const int64_t p99 = gLatenciesNs[(n * 99) / 100];
    const int64_t p999 = gLatenciesNs[(n * 999) / 1000];
    const int64_t p9999 = gLatenciesNs[std::min(n - 1, (n * 9999) / 10000)];
    printf("\nNew Order -> Ack latency (%zu samples):\n", n);
    printf(
        "  p50 %lld us | p90 %lld us | p99 %lld us | p99.9 %lld us | p99.99 "
        "%lld us\n",
        static_cast<long long>(p50) / 1000,
        static_cast<long long>(p90) / 1000,
        static_cast<long long>(p99) / 1000,
        static_cast<long long>(p999) / 1000,
        static_cast<long long>(p9999) / 1000);
  }
  return 0;
}
