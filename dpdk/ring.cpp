/* DPDK software-path benchmark: net_ring vdev, no real NIC, no network.
 * Answers a different question than bench_dpdk_rx.cpp: what does DPDK's
 * own mbuf/ring/ethdev API cost, isolated from NIC DMA and from this
 * box's flaky home network? A self-looping net_ring port (TX reappears
 * as RX on the same port) stands in for the NIC entirely.
 *
 * Same decode (itch::Decoder, itch_wire.h) and measurement shape as
 * bench_ingest_rx.cpp/bench_dpdk_rx.cpp: fixed warmup, fixed window,
 * ns/order.
 *
 * No EAL args needed on the command line - this binary builds its own
 * (--no-pci --no-huge --in-memory --vdev=net_ring0), all in-process, no
 * hugepage reservation, no root. Just run it: ./bench_dpdk_ring
 */

#include <rte_debug.h>
#include <rte_eal.h>
#include <rte_ethdev.h>
#include <rte_launch.h>
#include <rte_lcore.h>
#include <rte_mbuf.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <thread>

#include "itch_wire.h"
#include "types.h"

namespace {

constexpr uint16_t kItchEtherType = 0x88b5;
constexpr uint16_t kEthHeaderLen = 14;
constexpr uint16_t kBurstSize = 32;
constexpr uint16_t kNumDesc = 1024;
constexpr uint16_t kMsgsPerFrame = 32;
constexpr int kWarmupMs = 300;
constexpr int kMeasureMs = 1000;

void setup_port(uint16_t port_id, rte_mempool* pool) {
  rte_eth_conf port_conf{};
  if (rte_eth_dev_configure(port_id, 1, 1, &port_conf) < 0)
    rte_exit(EXIT_FAILURE, "port %u configure failed\n", port_id);
  if (rte_eth_rx_queue_setup(
          port_id, 0, kNumDesc, rte_eth_dev_socket_id(port_id), nullptr, pool) <
      0)
    rte_exit(EXIT_FAILURE, "port %u RX queue setup failed\n", port_id);
  if (rte_eth_tx_queue_setup(
          port_id, 0, kNumDesc, rte_eth_dev_socket_id(port_id), nullptr) < 0)
    rte_exit(EXIT_FAILURE, "port %u TX queue setup failed\n", port_id);
  if (rte_eth_dev_start(port_id) < 0)
    rte_exit(EXIT_FAILURE, "port %u start failed\n", port_id);
}

/* Builds 1 Ethernet frame carrying kMsgsPerFrame Add messages (plus a
   leading Stock Directory on the very first frame), same wire format
   itch_wire.h's encode_add/encode_stock_directory produce. */
size_t build_frame(uint8_t* buf, bool with_directory, int seq) {
  uint8_t* p = buf;
  std::memset(p, 0, kEthHeaderLen - 2);
  p[12] = static_cast<uint8_t>(kItchEtherType >> 8);
  p[13] = static_cast<uint8_t>(kItchEtherType);
  p += kEthHeaderLen;

  const Field symbol{'T', 'E', 'S', 'T'};
  const Field trader{'T', 'R', 'D', 'R'};
  if (with_directory) p += itch::encode_stock_directory(p, 0, symbol);
  for (int i = 0; i < kMsgsPerFrame; ++i) {
    t_order o{};
    o.symbol = symbol;
    o.trader = trader;
    o.side = static_cast<t_side>((seq + i) % 2);
    o.price = static_cast<t_price>(100 + ((seq + i) % 500));
    o.size = 100;
    p += itch::encode_add(p, 0, o);
  }
  return static_cast<size_t>(p - buf);
}

struct Window {
  long long orders = 0;
};

/* Shared state for the 2 EAL lcore worker threads below. Plain
   std::thread was tried first and was wildly unstable (200ns/order some
   runs, 200,000ns/order others) - non-EAL threads calling DPDK's mempool
   API fall onto a slower/unstable path (no registered per-lcore mempool
   cache slot). rte_eal_remote_launch fixes it: both threads become real
   EAL lcores, same as any other DPDK application's worker threads. */
struct Shared {
  rte_mempool* pool;
  uint16_t port_id;
  std::atomic<bool> stop{false};
  std::atomic<bool> measuring{false};
  Window w;
};

/* Bursts of kBurstSize, not 1-at-a-time: DPDK's whole cost model assumes
   amortizing the tx_burst/rx_burst call over many mbufs, same reason
   real NIC drivers batch descriptor rings. rte_pktmbuf_alloc_bulk pulls
   kBurstSize mbufs from the pool in 1 call instead of kBurstSize calls,
   same amortization on the allocator side. */
int producer_fn(void* arg) {
  Shared& s = *static_cast<Shared*>(arg);
  int seq = 0;
  bool first = true;
  rte_mbuf* bufs[kBurstSize];
  while (!s.stop.load(std::memory_order_relaxed)) {
    if (rte_pktmbuf_alloc_bulk(s.pool, bufs, kBurstSize) != 0) continue;
    for (uint16_t i = 0; i < kBurstSize; ++i) {
      uint8_t* data = rte_pktmbuf_mtod(bufs[i], uint8_t*);
      const size_t len = build_frame(data, first, seq);
      first = false;
      bufs[i]->data_len = static_cast<uint16_t>(len);
      bufs[i]->pkt_len = static_cast<uint16_t>(len);
      seq += kMsgsPerFrame;
    }
    const uint16_t sent = rte_eth_tx_burst(s.port_id, 0, bufs, kBurstSize);
    for (uint16_t i = sent; i < kBurstSize; ++i) rte_pktmbuf_free(bufs[i]);
  }
  return 0;
}

int consumer_fn(void* arg) {
  Shared& s = *static_cast<Shared*>(arg);
  itch::Decoder dec;
  rte_mbuf* bufs[kBurstSize];
  long long local = 0;
  while (!s.stop.load(std::memory_order_relaxed)) {
    const uint16_t nb_rx = rte_eth_rx_burst(s.port_id, 0, bufs, kBurstSize);
    for (uint16_t i = 0; i < nb_rx; ++i) {
      rte_mbuf* m = bufs[i];
      const uint16_t len = rte_pktmbuf_pkt_len(m);
      if (len > kEthHeaderLen) {
        const uint8_t* data = rte_pktmbuf_mtod(m, const uint8_t*);
        const uint8_t* p = data + kEthHeaderLen;
        const uint8_t* const end = data + len;
        while (p < end) {
          t_order out;
          const size_t consumed = dec.decode(p, out);
          if (consumed == 0) break;
          p += consumed;
          if (s.measuring.load(std::memory_order_relaxed)) ++local;
        }
      }
      rte_pktmbuf_free(m);
    }
  }
  s.w.orders = local;
  return 0;
}

}  // namespace

int main() {
  char arg0[] = "bench_dpdk_ring";
  char arg1[] = "-l";
  char arg2[] = "0-2";
  char arg3[] = "--no-pci";
  char arg4[] = "--no-huge";
  char arg5[] = "-m";
  char arg6[] = "128";
  char arg7[] = "--in-memory";
  char arg8[] = "--vdev=net_ring0";
  char* argv[] = {arg0, arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8};
  if (rte_eal_init(9, argv) < 0) rte_exit(EXIT_FAILURE, "EAL init failed\n");

  uint16_t port_id = RTE_MAX_ETHPORTS;
  RTE_ETH_FOREACH_DEV(port_id) break;
  if (port_id == RTE_MAX_ETHPORTS)
    rte_exit(EXIT_FAILURE, "net_ring0 port not found\n");

  rte_mempool* pool = rte_pktmbuf_pool_create("bench_dpdk_ring_pool",
                                              8192,
                                              256,
                                              0,
                                              RTE_MBUF_DEFAULT_BUF_SIZE,
                                              rte_eth_dev_socket_id(port_id));
  if (!pool) rte_exit(EXIT_FAILURE, "mbuf pool create failed\n");

  setup_port(port_id, pool);

  printf("DPDK ring bench: net_ring0, no NIC, no network, in-process only\n");
  printf("warmup %dms, measure %dms, %d msgs/frame\n\n",
         kWarmupMs,
         kMeasureMs,
         kMsgsPerFrame);

  Shared shared;
  shared.pool = pool;
  shared.port_id = port_id;

  unsigned lcores[2];
  unsigned n_lcores = 0;
  unsigned lcore_id;
  RTE_LCORE_FOREACH_WORKER(lcore_id) {
    if (n_lcores < 2) lcores[n_lcores++] = lcore_id;
  }
  if (n_lcores < 2)
    rte_exit(EXIT_FAILURE, "need 2 worker lcores, got %u\n", n_lcores);

  rte_eal_remote_launch(producer_fn, &shared, lcores[0]);
  rte_eal_remote_launch(consumer_fn, &shared, lcores[1]);

  std::this_thread::sleep_for(std::chrono::milliseconds(kWarmupMs));
  const auto t0 = std::chrono::steady_clock::now();
  shared.measuring.store(true, std::memory_order_relaxed);
  std::this_thread::sleep_for(std::chrono::milliseconds(kMeasureMs));
  shared.measuring.store(false, std::memory_order_relaxed);
  const auto t1 = std::chrono::steady_clock::now();
  shared.stop.store(true, std::memory_order_relaxed);

  rte_eal_wait_lcore(lcores[0]);
  rte_eal_wait_lcore(lcores[1]);

  const double elapsed_ns =
      std::chrono::duration<double, std::nano>(t1 - t0).count();
  const Window& w = shared.w;
  if (w.orders == 0) {
    printf("orders decoded: 0\n");
  } else {
    const double ns_per_order = elapsed_ns / static_cast<double>(w.orders);
    printf("orders decoded: %lld over %.0fms\n", w.orders, elapsed_ns / 1e6);
    printf("%.1f ns/order, %.2f M orders/s\n",
           ns_per_order,
           1000.0 / ns_per_order);
  }

  rte_eth_dev_stop(port_id);
  rte_eth_dev_close(port_id);
  return 0;
}
