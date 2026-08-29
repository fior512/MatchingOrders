/* End-to-end pipeline: real loopback UDP -> ITCH-modeled decode -> real
 * matching engine (shard.h), wired together for the first time. Every
 * number before this file was a separate stage measured in isolation
 * (bench_ingest.cpp: decode alone; bench_ingest_rx.cpp: RX+decode, no
 * matching; bench_sharded.cpp: matching, fed from a preloaded/in-memory
 * queue, no real I/O). This answers whether the per-stage numbers predict
 * the wired-together number, or whether there's an interaction cost
 * (shared cache between decode and matching, queue backpressure) that
 * per-stage measurement can't show.
 *
 * Prediction, written down before running (see PERFORMANCE.md): RX is the
 * measured floor at ~12-14 M orders/s (32 msgs/datagram, 0 drops in
 * bench_ingest_rx.cpp). Matching capacity (298-348 M orders/s) and decode
 * capacity (877-901 M orders/s) are both far above that. End-to-end should
 * land close to the RX floor; materially below it would mean a real
 * interaction cost the per-stage numbers missed.
 *
 * Single symbol only (matches raw_feed's own shape): this does NOT test
 * TODO item 3's open question (does submitBatch()'s hand-amortized lookup
 * win once symbolId is decoded at runtime with multiple symbols
 * interleaved) - a decoded symbolId here is still constant across the run
 * in practice, same as the existing per-destination benchmark. Left
 * unanswered, not claimed either way.
 *
 * Separate binary, never touches score.cpp/test.cpp.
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

#include "cpu_topology.h"
#include "itch_wire.h"
#include "score_feed.h"
#include "shard.h"
#include "types.h"

// Per-shard counter (shard.h's t_currentShard), not a shared atomic: see
// bench_sharded.cpp for why (serializes trades on 1 cache line otherwise).
void execution(t_execution) {
  if (OB::t_currentShard != nullptr) OB::t_currentShard->recordExecution();
}


namespace {

constexpr long long kExecsPerReplay = 33774;  // 1 pass of raw_feed, 1 shard
constexpr int kMeasureMs = 300;
constexpr int kWarmupMs = 100;
constexpr int kRepeatsPerSetting = 5;

Field makeSymbol() { return Field{'S', 'Y', 'M', 0}; }

long long udp_rcvbuf_errors() {
  FILE* f = fopen("/proc/net/snmp", "r");
  if (!f) return -1;
  char line[512];
  long long result = -1;
  bool have_header = false;
  int rcvbuf_col = -1;
  while (fgets(line, sizeof(line), f)) {
    if (strncmp(line, "Udp:", 4) != 0) continue;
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
  }
  fclose(f);
  return result;
}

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

/* Phase 1: correctness, no sockets, no threading. Decodes the encoded feed
   straight into the real matching engine (1 shard) and checks the
   execution count against the known constant bench_sharded.cpp also uses.
   Validates decode->engine wiring independent of any UDP behavior. */
bool run_correctness_check(const std::vector<uint8_t>& wire, int n) {
  const std::vector<int> cpus = cputopo::pick_cpus(1);
  OB::ShardedExchange exch(1, cpus);
  const uint32_t symbolId = exch.registerSymbolOnShard(makeSymbol(), 0);
  exch.start();

  itch::Decoder dec;
  const uint8_t* p = wire.data();
  const uint8_t* const end = wire.data() + wire.size();
  while (p < end) {
    t_order out;
    const bool is_directory = (p[0] == itch::kStockDirectory);
    p += dec.decode(p, out);
    if (is_directory) continue;
    if (out.price == 0)
      exch.cancel(symbolId, out.size);
    else
      exch.submit(symbolId, out);
  }
  exch.drain();

  const uint64_t got = exch.totalExecutions();
  exch.stop();

  printf(
      "correctness: %d orders decoded through real engine, %llu "
      "executions (expected %lld)\n",
      n,
      static_cast<unsigned long long>(got),
      kExecsPerReplay);
  return got == static_cast<uint64_t>(kExecsPerReplay);
}

struct RunResult {
  double ns_per_order = -1.0;
  long long drops = -1;
  long long orders_submitted = 0;
};

/* Phase 2: 1 measurement window at a fixed messages-per-packet setting.
   3 threads, 3 pinned cores: sender (simulates the wire), RX+decode+enqueue
   (recv -> itch::Decoder -> exch.submit()/cancel(), 1 producer thread, the
   contract shard.h requires), and the shard's own matching worker
   (spawned by exch.start()). ns_per_order covers everything from the
   sender's send() to the order landing in the engine's queue - matching
   itself happens concurrently on the 3rd core, not included in the
   timing, same reasoning as bench_sharded.cpp's producer-only table:
   matching capacity (298-348 M/s) is so far above every other stage here
   that including or excluding its own compute time doesn't change which
   stage is the bottleneck. */
RunResult run_one(const std::vector<uint8_t>& wire,
                  const std::vector<size_t>& offsets,
                  int n,
                  int messages_per_packet,
                  const std::vector<int>& cpus) {
  OB::ShardedExchange exch(1, {cpus[0]});
  const uint32_t symbolId = exch.registerSymbolOnShard(makeSymbol(), 0);
  exch.start();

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
  timeval tv{0, 20000};  // 20ms
  setsockopt(rx, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

  std::atomic<bool> stop{false};
  std::atomic<bool> measuring{false};
  std::atomic<long long> orders_in_window{0};

  /* Directory handshake: retried past SO_RCVTIMEO, needs to actually
     arrive (unlike the measured loop below, which tolerates loss). */
  itch::Decoder dec;
  {
    uint8_t buf[2048];
    ssize_t got = -1;
    for (int attempt = 0; attempt < 50 && got <= 0; ++attempt) {
      ssize_t sent = send(tx, wire.data(), offsets[0], 0);
      (void)sent;
      got = recv(rx, buf, sizeof(buf), 0);
    }
    if (got > 0) {
      const uint8_t* p = buf;
      const uint8_t* const end = buf + got;
      while (p < end) {
        t_order dummy;
        p += dec.decode(p, dummy);
      }
    }
  }

  const long long drops_before = udp_rcvbuf_errors();

  std::thread sender([&]() {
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

  std::thread rx_decode_enqueue([&]() {
    uint8_t buf[65536];
    size_t decoded_since_reset = 0;
    long long local_count = 0;
    while (!stop.load(std::memory_order_relaxed)) {
      const ssize_t got = recv(rx, buf, sizeof(buf), 0);
      if (got <= 0) continue;
      const uint8_t* p = buf;
      const uint8_t* const end = buf + got;
      while (p < end) {
        t_order out;
        p += dec.decode(p, out);
        if (out.price == 0)
          exch.cancel(symbolId, out.size);
        else
          exch.submit(symbolId, out);
        if (measuring.load(std::memory_order_relaxed)) ++local_count;
        /* Bounds the live order arena (kMaxNumOrders = 101000, see
           constants.h): without this, a long enough window keeps piling
           up Adds through the same never-reset book and overflows a
           fixed-size arena with no bounds check, by design (see
           order_book.cpp). Resets well under capacity; doesn't need to
           line up with the sender's own wrap point (drops already break
           that alignment, see PERFORMANCE.md), it only needs to happen
           before the arena fills. */
        if (++decoded_since_reset == static_cast<size_t>(n)) {
          exch.resetSymbol(symbolId);
          decoded_since_reset = 0;
        }
      }
    }
    orders_in_window.fetch_add(local_count, std::memory_order_relaxed);
  });

  pin(sender, cpus[1]);
  pin(rx_decode_enqueue, cpus[2]);

  std::this_thread::sleep_for(std::chrono::milliseconds(kWarmupMs));
  const auto t0 = std::chrono::steady_clock::now();
  measuring.store(true, std::memory_order_relaxed);
  std::this_thread::sleep_for(std::chrono::milliseconds(kMeasureMs));
  measuring.store(false, std::memory_order_relaxed);
  const auto t1 = std::chrono::steady_clock::now();
  stop.store(true, std::memory_order_relaxed);

  sender.join();
  rx_decode_enqueue.join();

  const long long drops_after = udp_rcvbuf_errors();

  close(rx);
  close(tx);
  exch.stop();

  const double elapsed_ns =
      std::chrono::duration<double, std::nano>(t1 - t0).count();
  const long long orders = orders_in_window.load();
  RunResult result;
  result.ns_per_order =
      orders > 0 ? elapsed_ns / static_cast<double>(orders) : -1.0;
  result.drops = (drops_before >= 0 && drops_after >= 0)
                     ? (drops_after - drops_before)
                     : -1;
  result.orders_submitted = orders;
  return result;
}

}  // namespace


int main() {
  const int n = sizeof(raw_feed) / sizeof(t_order);
  std::vector<size_t> offsets;
  const std::vector<uint8_t> wire = itch::encode_feed(raw_feed, n, &offsets);

  printf("=== Phase 1: correctness (decode -> real engine, no sockets) ===\n");
  const bool ok = run_correctness_check(wire, n);
  printf("%s\n\n", ok ? "PASS" : "FAIL");
  if (!ok) return 1;

  printf("=== Phase 2: end-to-end throughput (real loopback UDP) ===\n");
  const std::vector<int> cpus = cputopo::pick_cpus(3);
  printf("shard cpu %d, sender cpu %d, rx+decode+enqueue cpu %d\n",
         cpus[0],
         cpus[1],
         cpus[2]);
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
    int ok_runs = 0;
    for (int r = 0; r < kRepeatsPerSetting; ++r) {
      const RunResult res = run_one(wire, offsets, n, step, cpus);
      if (res.ns_per_order <= 0) continue;
      if (best < 0 || res.ns_per_order < best) best = res.ns_per_order;
      sum += res.ns_per_order;
      if (res.drops >= 0)
        drops_total += res.drops;
      else
        drops_known = false;
      ++ok_runs;
    }
    if (ok_runs == 0) {
      printf("%-18d %12s %12s %12s\n", step, "n/a", "n/a", "n/a");
      continue;
    }
    const double mean = sum / ok_runs;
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
