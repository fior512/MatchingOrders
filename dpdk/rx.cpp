/* DPDK RX benchmark: kernel-bypass counterpart to bench_ingest_rx.cpp.
 * Same decode (itch::Decoder, see itch_wire.h) and same measurement shape
 * (fixed warmup, fixed measurement window, ns/order), swapping the
 * loopback-UDP send()/recv() path for rte_eth_rx_burst() against a real
 * NIC bound to vfio-pci. See PERFORMANCE.md item 5.
 *
 * Frames are raw Ethernet, not UDP: no IP/UDP header to parse, no port to
 * bind. kItchEtherType (0x88b5, IEEE 802 "Local Experimental Ethertype 1",
 * never assigned to a real protocol) tags frames this decoder should read;
 * anything else on the wire (ARP, LLDP, real LAN traffic reaching this
 * NIC) is counted separately and skipped, never fed to the decoder.
 *
 * This binary only receives. A separate sender (another host on the same
 * L2 segment, addressing kItchEtherType frames to this NIC's MAC) is
 * required to put a real number on it - see PERFORMANCE.md for the
 * companion sender.
 *
 * Run: sudo ./bench_dpdk_rx -l 0-1 -n 4 -a <pci addr>
 * (EAL args before the binary's own; this binary takes no args of its own)
 */

#include <rte_debug.h>
#include <rte_eal.h>
#include <rte_ethdev.h>
#include <rte_mbuf.h>

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>

#include "itch_wire.h"
#include "types.h"

namespace {

constexpr uint16_t kItchEtherType = 0x88b5;
constexpr uint16_t kEthHeaderLen = 14;
constexpr uint16_t kBurstSize = 32;
constexpr uint16_t kNumRxDesc = 1024;
constexpr int kWarmupMs = 500;
constexpr int kMeasureMs = 2000;
constexpr int kMaxWaitMs = 60000;
constexpr int kWaitProgressMs = 2000;

uint16_t first_available_port() {
  uint16_t port_id;
  RTE_ETH_FOREACH_DEV(port_id) { return port_id; }
  return RTE_MAX_ETHPORTS;
}

void setup_port(uint16_t port_id, rte_mempool* pool) {
  rte_eth_conf port_conf{};
  if (rte_eth_dev_configure(port_id, 1, 0, &port_conf) < 0)
    rte_exit(EXIT_FAILURE, "port %u configure failed\n", port_id);
  if (rte_eth_rx_queue_setup(port_id,
                             0,
                             kNumRxDesc,
                             rte_eth_dev_socket_id(port_id),
                             nullptr,
                             pool) < 0)
    rte_exit(EXIT_FAILURE, "port %u RX queue setup failed\n", port_id);
  if (rte_eth_dev_start(port_id) < 0)
    rte_exit(EXIT_FAILURE, "port %u start failed\n", port_id);
  rte_eth_promiscuous_enable(port_id);
}

struct Window {
  long long orders = 0;
  long long itch_frames = 0;
  long long other_frames = 0;
};

enum class Phase { kWaiting, kWarmup, kMeasuring, kDone };

/* Drains the RX ring continuously; counts orders only while in kMeasuring.
   Starts in kWaiting: the sender runs on a separate machine, no way to
   synchronize its start time with this process's launch, so this loop
   waits for the first tagged frame to actually arrive before starting its
   own clock - removes the need to hand-time 2 commands on 2 machines
   within a fixed window. Same shape as bench_ingest_rx.cpp's consumer
   loop otherwise, no separate producer thread here - DPDK's traffic
   source is external, not spawned by this binary. */
Window drain(uint16_t port_id) {
  itch::Decoder dec;
  rte_mbuf* bufs[kBurstSize];
  Window w;

  Phase phase = Phase::kWaiting;
  const auto wait_deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(kMaxWaitMs);
  auto next_progress_print = std::chrono::steady_clock::now() +
                             std::chrono::milliseconds(kWaitProgressMs);
  std::chrono::steady_clock::time_point phase_until;

  for (;;) {
    const auto now = std::chrono::steady_clock::now();
    if (phase == Phase::kWaiting) {
      if (now >= wait_deadline) {
        fprintf(
            stderr, "no tagged traffic after %dms, giving up\n", kMaxWaitMs);
        return w;
      }
      if (now >= next_progress_print) {
        fprintf(stderr, "still waiting for tagged traffic...\n");
        next_progress_print = now + std::chrono::milliseconds(kWaitProgressMs);
      }
    } else if (phase == Phase::kWarmup && now >= phase_until) {
      phase = Phase::kMeasuring;
      phase_until = now + std::chrono::milliseconds(kMeasureMs);
    } else if (phase == Phase::kMeasuring && now >= phase_until) {
      return w;
    }

    const uint16_t nb_rx = rte_eth_rx_burst(port_id, 0, bufs, kBurstSize);
    for (uint16_t i = 0; i < nb_rx; ++i) {
      rte_mbuf* m = bufs[i];
      const uint16_t len = rte_pktmbuf_pkt_len(m);
      if (len > kEthHeaderLen) {
        const uint8_t* data = rte_pktmbuf_mtod(m, const uint8_t*);
        const uint16_t ethertype =
            static_cast<uint16_t>((data[12] << 8) | data[13]);
        if (ethertype == kItchEtherType) {
          if (phase == Phase::kWaiting) {
            phase = Phase::kWarmup;
            phase_until = now + std::chrono::milliseconds(kWarmupMs);
          }
          const bool measuring = (phase == Phase::kMeasuring);
          if (measuring) ++w.itch_frames;
          const uint8_t* p = data + kEthHeaderLen;
          const uint8_t* const end = data + len;
          while (p < end) {
            t_order out;
            const size_t consumed = dec.decode(p, out);
            if (consumed == 0) break;
            p += consumed;
            if (measuring) ++w.orders;
          }
        } else if (phase == Phase::kMeasuring) {
          ++w.other_frames;
        }
      }
      rte_pktmbuf_free(m);
    }
  }
}

}  // namespace

int main(int argc, char** argv) {
  const int parsed = rte_eal_init(argc, argv);
  if (parsed < 0) rte_exit(EXIT_FAILURE, "EAL init failed\n");

  const uint16_t port_id = first_available_port();
  if (port_id == RTE_MAX_ETHPORTS)
    rte_exit(EXIT_FAILURE, "no DPDK-bound port found - pass -a <pci addr>\n");

  rte_mempool* pool = rte_pktmbuf_pool_create("bench_dpdk_rx_pool",
                                              8192,
                                              256,
                                              0,
                                              RTE_MBUF_DEFAULT_BUF_SIZE,
                                              rte_eth_dev_socket_id(port_id));
  if (!pool) rte_exit(EXIT_FAILURE, "mbuf pool create failed\n");

  setup_port(port_id, pool);

  rte_ether_addr mac{};
  rte_eth_macaddr_get(port_id, &mac);
  printf("DPDK RX bench: port %u, MAC %02x:%02x:%02x:%02x:%02x:%02x\n",
         port_id,
         mac.addr_bytes[0],
         mac.addr_bytes[1],
         mac.addr_bytes[2],
         mac.addr_bytes[3],
         mac.addr_bytes[4],
         mac.addr_bytes[5]);
  printf(
      "EtherType filter: 0x%04x. Waiting up to %dms for first tagged frame,\n"
      "then %dms warmup, then measuring %dms - start the sender any time.\n",
      kItchEtherType,
      kMaxWaitMs,
      kWarmupMs,
      kMeasureMs);
  printf(
      "Needs an external sender on this L2 segment - see PERFORMANCE.md.\n\n");

  const Window w = drain(port_id);

  printf("itch-tagged frames: %lld, other frames seen (ignored): %lld\n",
         w.itch_frames,
         w.other_frames);
  if (w.orders == 0) {
    printf(
        "orders decoded: 0 - no traffic received. Run the sender and retry.\n");
  } else {
    const double elapsed_ns = static_cast<double>(kMeasureMs) * 1e6;
    const double ns_per_order = elapsed_ns / static_cast<double>(w.orders);
    printf("orders decoded: %lld over %dms\n", w.orders, kMeasureMs);
    printf("%.1f ns/order, %.2f M orders/s\n",
           ns_per_order,
           1000.0 / ns_per_order);
  }

  rte_eth_dev_stop(port_id);
  rte_eth_dev_close(port_id);
  return 0;
}
