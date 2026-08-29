/* Syscall/RX amortization benchmark: sweeps messages-per-datagram over a
 * real loopback UDP socket. Reports ns/order for send() + kernel delivery
 * + recv() + decode, combined - not recv/decode alone: on Linux, loopback
 * UDP delivery runs synchronously inside the sender's send() syscall, so
 * the two sides aren't separable with plain sockets. Answers item 5's
 * actual open question ("does kernel-bypass RX matter here") with a
 * number instead of an assumption - decode alone (see bench_ingest.cpp,
 * ~1.1 ns/order) never touches a syscall, so it cannot show this cost.
 * This benchmark measures how that combined cost spreads as
 * messages-per-datagram grows.
 *
 * Separate binary, loopback only, never touches score.cpp/test.cpp: I/O
 * anywhere near the measured region there would break the upstream 80.53
 * score comparison (see PERFORMANCE.md).
 *
 * Shape: 1 producer thread sends the encoded feed continuously over UDP,
 * wrapping around at the end; 1 consumer thread recv()s and decodes,
 * counting orders over a fixed measurement window per messages-per-packet
 * setting. Pipelined, not preloaded-then-drained: preloading would need a
 * socket receive buffer sized for a whole feed pass, well past what an
 * unprivileged process can raise SO_RCVBUF to.
 */

#include <arpa/inet.h>
#include <netinet/in.h>
#include <pthread.h>
#include <sched.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>
#include <vector>

#include "itch_wire.h"
#include "score_feed.h"
#include "types.h"

namespace {

constexpr int kMeasureMs = 300;
constexpr int kWarmupMs = 100;
constexpr int kRepeatsPerSetting = 5;

void pin(std::thread& t, int cpu) {
#ifndef __MACH__
  cpu_set_t set;
  CPU_ZERO(&set);
  CPU_SET(cpu, &set);
  pthread_setaffinity_np(t.native_handle(), sizeof(set), &set);
#else
  (void)t;
  (void)cpu;
#endif
}

/* System-wide UDP receive-buffer-drop counter (RcvbufErrors), not
   per-socket: Linux doesn't expose a per-socket drop count without
   SO_RXQ_OVFL cmsg plumbing. Fine here since nothing else on this box
   generates meaningful UDP traffic during a run; a shared box would need
   the per-socket path instead. */
long long udp_rcvbuf_errors() {
  FILE* f = fopen("/proc/net/snmp", "r");
  if (!f) return -1;
  char line[512];
  long long result = -1;
  bool have_header = false;
  int rcvbuf_col = -1;
  while (fgets(line, sizeof(line), f)) {
    if (strncmp(line, "Udp:", 4) != 0) continue;
    char label[16];
    char* saveptr = nullptr;
    char* tok = strtok_r(line, " \t\n", &saveptr);
    (void)tok;  // "Udp:"
    int col = 0;
    if (!have_header) {
      while ((tok = strtok_r(nullptr, " \t\n", &saveptr)) != nullptr) {
        if (strcmp(tok, "RcvbufErrors") == 0) rcvbuf_col = col;
        ++col;
      }
      have_header = true;
    } else {
      while ((tok = strtok_r(nullptr, " \t\n", &saveptr)) != nullptr) {
        if (col == rcvbuf_col) {
          result = atoll(tok);
          break;
        }
        ++col;
      }
    }
    (void)label;
  }
  fclose(f);
  return result;
}

struct RunResult {
  double ns_per_order = -1.0;
  long long drops = -1;
};

/* Runs 1 measurement window at a fixed messages-per-packet setting.
   ns_per_order covers loopback UDP send() + kernel delivery + recv() +
   decode together, not recv()/decode alone: on Linux, loopback UDP
   delivery runs synchronously in the sender's send() syscall, so the two
   sides aren't separable with plain sockets. */
RunResult run_one(const std::vector<uint8_t>& wire,
                  const std::vector<size_t>& offsets,
                  int n,
                  int messages_per_packet) {
  int rx = socket(AF_INET, SOCK_DGRAM, 0);
  int tx = socket(AF_INET, SOCK_DGRAM, 0);

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = 0;
  bind(rx, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));

  socklen_t alen = sizeof(addr);
  getsockname(rx, reinterpret_cast<sockaddr*>(&addr), &alen);
  connect(tx, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));

  const int want_rcvbuf = 1 << 20;
  setsockopt(rx, SOL_SOCKET, SO_RCVBUF, &want_rcvbuf, sizeof(want_rcvbuf));

  /* recv() times out instead of blocking forever: without this, the
     consumer can be parked in recv() with no packet coming after `stop`
     is set (producer already exited, nothing left to wake it). */
  timeval tv{0, 20000};  // 20ms
  setsockopt(rx, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

  std::atomic<bool> stop{false};
  std::atomic<bool> measuring{false};
  std::atomic<long long> orders_in_window{0};

  /* Directory prefix sent once, synchronously, before either loop starts:
     seeds the receiver's locate table. Loopback preserves send order on a
     single flow in practice; noted as an assumption, not a protocol
     guarantee. Retries past SO_RCVTIMEO timeouts: this handshake, unlike
     the measured loop below, needs the packet to actually arrive. */
  {
    uint8_t buf[2048];
    ssize_t got = -1;
    for (int attempt = 0; attempt < 50 && got <= 0; ++attempt) {
      ssize_t sent = send(tx, wire.data(), offsets[0], 0);
      (void)sent;
      got = recv(rx, buf, sizeof(buf), 0);
    }
  }

  const long long drops_before = udp_rcvbuf_errors();

  std::thread producer([&]() {
    size_t i = 0;
    while (!stop.load(std::memory_order_relaxed)) {
      const size_t j = std::min(static_cast<size_t>(n),
                                i + static_cast<size_t>(messages_per_packet));
      const size_t start = offsets[i];
      const size_t end =
          (j < static_cast<size_t>(n)) ? offsets[j] : wire.size();
      send(tx, wire.data() + start, end - start, 0);
      i = (j >= static_cast<size_t>(n)) ? 0 : j;
    }
  });

  std::thread consumer([&]() {
    itch::Decoder dec;
    uint8_t buf[65536];
    long long local_count = 0;
    while (!stop.load(std::memory_order_relaxed)) {
      const ssize_t got = recv(rx, buf, sizeof(buf), 0);
      if (got <= 0) continue;
      const uint8_t* p = buf;
      const uint8_t* const end = buf + got;
      while (p < end) {
        t_order out;
        p += dec.decode(p, out);
        if (measuring.load(std::memory_order_relaxed)) ++local_count;
      }
    }
    orders_in_window.fetch_add(local_count, std::memory_order_relaxed);
  });

  pin(producer, 2);
  pin(consumer, 3);

  std::this_thread::sleep_for(std::chrono::milliseconds(kWarmupMs));
  const auto t0 = std::chrono::steady_clock::now();
  measuring.store(true, std::memory_order_relaxed);
  std::this_thread::sleep_for(std::chrono::milliseconds(kMeasureMs));
  measuring.store(false, std::memory_order_relaxed);
  const auto t1 = std::chrono::steady_clock::now();
  stop.store(true, std::memory_order_relaxed);

  /* Both threads exit within 1 SO_RCVTIMEO interval of `stop`: producer
     checks it between sends (always progresses); consumer's recv() times
     out every 20ms even with nothing left arriving. */
  producer.join();
  consumer.join();

  const long long drops_after = udp_rcvbuf_errors();

  close(rx);
  close(tx);

  const double elapsed_ns =
      std::chrono::duration<double, std::nano>(t1 - t0).count();
  const long long orders = orders_in_window.load();
  RunResult result;
  result.ns_per_order =
      orders > 0 ? elapsed_ns / static_cast<double>(orders) : -1.0;
  result.drops = (drops_before >= 0 && drops_after >= 0)
                     ? (drops_after - drops_before)
                     : -1;
  return result;
}

}  // namespace


int main() {
  const int n = sizeof(raw_feed) / sizeof(t_order);
  std::vector<size_t> offsets;
  const std::vector<uint8_t> wire = itch::encode_feed(raw_feed, n, &offsets);

  printf(
      "ingest RX amortization (ITCH-modeled, loopback UDP send+recv+decode)\n");
  printf("%-18s %12s %12s %12s\n",
         "msgs/packet",
         "ns/order",
         "M orders/s",
         "drops(sum)");
  for (int step : {1, 8, 32, 128, 512}) {
    double best = -1.0;
    double sum = 0.0;
    long long drops_total = 0;
    bool drops_known = true;
    int ok = 0;
    for (int r = 0; r < kRepeatsPerSetting; ++r) {
      const RunResult res = run_one(wire, offsets, n, step);
      if (res.ns_per_order <= 0) continue;
      if (best < 0 || res.ns_per_order < best) best = res.ns_per_order;
      sum += res.ns_per_order;
      if (res.drops >= 0)
        drops_total += res.drops;
      else
        drops_known = false;
      ++ok;
    }
    if (ok == 0) {
      printf("%-18d %12s %12s %12s\n", step, "n/a", "n/a", "n/a");
      continue;
    }
    const double mean = sum / ok;
    char drops_str[32];
    if (drops_known)
      snprintf(drops_str, sizeof(drops_str), "%lld", drops_total);
    else
      snprintf(drops_str, sizeof(drops_str), "n/a");
    printf("%-18d %12.1f %12.2f %12s   (best %.1f ns/order)\n",
           step,
           mean,
           1000.0 / mean,
           drops_str,
           best);
  }
  return 0;
}
