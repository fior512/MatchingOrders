// Multi-threaded raw-Ethernet ITCH-wire traffic generator, companion to
// bench_dpdk_rx.cpp / dpdk/rx.cpp. N worker threads, each its own
// AF_PACKET socket, same pre-built frame, pinned to distinct quiet
// physical cores (cpu_topology.h). --engine selects Taskflow's executor
// (work-stealing thread pool, not its default task-graph usecase) or raw
// std::thread - see PERFORMANCE.md, they tie here since threads are
// long-lived, not respawned per unit of work.
//
// Needs root (raw sockets).
// Usage:
//   sudo ./itch_traffic_gen --iface eth0 --dst-mac 58:11:22:bb:fc:8e --duration 5 --msgs-per-frame 32 --threads 4 --engine taskflow

#include <arpa/inet.h>
#include <net/if.h>
#include <netpacket/packet.h>
#include <sys/ioctl.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <future>
#include <string>
#include <taskflow/taskflow.hpp>
#include <thread>
#include <vector>

#include "cpu_topology.h"

namespace {

constexpr uint16_t kEtherType = 0x88B5;
constexpr uint8_t kAdd = 'A';
constexpr uint8_t kStockDirectory = 'R';

void mac_from_str(const std::string& s, uint8_t out[6]) {
  unsigned b[6];
  if (sscanf(s.c_str(),
             "%x:%x:%x:%x:%x:%x",
             &b[0],
             &b[1],
             &b[2],
             &b[3],
             &b[4],
             &b[5]) != 6) {
    fprintf(stderr, "bad MAC: %s\n", s.c_str());
    exit(1);
  }
  for (int i = 0; i < 6; ++i) out[i] = static_cast<uint8_t>(b[i]);
}

void iface_mac(const std::string& iface, uint8_t out[6]) {
  int fd = socket(AF_INET, SOCK_DGRAM, 0);
  ifreq ifr{};
  strncpy(ifr.ifr_name, iface.c_str(), IFNAMSIZ - 1);
  if (ioctl(fd, SIOCGIFHWADDR, &ifr) < 0) {
    perror("SIOCGIFHWADDR");
    exit(1);
  }
  memcpy(out, ifr.ifr_hwaddr.sa_data, 6);
  close(fd);
}

int iface_index(const std::string& iface) {
  int fd = socket(AF_INET, SOCK_DGRAM, 0);
  ifreq ifr{};
  strncpy(ifr.ifr_name, iface.c_str(), IFNAMSIZ - 1);
  if (ioctl(fd, SIOCGIFINDEX, &ifr) < 0) {
    perror("SIOCGIFINDEX");
    exit(1);
  }
  close(fd);
  return ifr.ifr_ifindex;
}

// Big-endian put helpers - matches itch_wire.h's on-wire layout.
uint8_t* put_u8(uint8_t* p, uint8_t v) {
  *p = v;
  return p + 1;
}
uint8_t* put_u16(uint8_t* p, uint16_t v) {
  uint16_t be = htons(v);
  memcpy(p, &be, 2);
  return p + 2;
}
uint8_t* put_u32(uint8_t* p, uint32_t v) {
  uint32_t be = htonl(v);
  memcpy(p, &be, 4);
  return p + 4;
}

std::vector<uint8_t> build_directory(uint16_t locate, const char symbol[4]) {
  std::vector<uint8_t> out(1 + 2 + 4);
  uint8_t* p = out.data();
  p = put_u8(p, kStockDirectory);
  p = put_u16(p, locate);
  memcpy(p, symbol, 4);
  return out;
}

std::vector<uint8_t> build_add(uint16_t locate,
                               const char trader[4],
                               uint8_t side,
                               uint16_t price,
                               uint32_t size) {
  std::vector<uint8_t> out(1 + 2 + 4 + 1 + 2 + 4);
  uint8_t* p = out.data();
  p = put_u8(p, kAdd);
  p = put_u16(p, locate);
  memcpy(p, trader, 4);
  p += 4;
  p = put_u8(p, side);
  p = put_u16(p, price);
  p = put_u32(p, size);
  return out;
}

std::vector<uint8_t> build_frame(const uint8_t dst[6],
                                 const uint8_t src[6],
                                 const std::vector<uint8_t>& payload) {
  std::vector<uint8_t> frame(6 + 6 + 2 + payload.size());
  memcpy(frame.data(), dst, 6);
  memcpy(frame.data() + 6, src, 6);
  uint16_t et = htons(kEtherType);
  memcpy(frame.data() + 12, &et, 2);
  memcpy(frame.data() + 14, payload.data(), payload.size());
  return frame;
}

}  // namespace


int main(int argc, char** argv) {
  std::string iface, dst_mac_str;
  double duration = 5.0;
  int msgs_per_frame = 32;
  int threads = static_cast<int>(std::thread::hardware_concurrency());
  std::string engine = "taskflow";

  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    auto next = [&]() -> std::string { return argv[++i]; };
    if (a == "--iface")
      iface = next();
    else if (a == "--dst-mac")
      dst_mac_str = next();
    else if (a == "--duration")
      duration = std::stod(next());
    else if (a == "--msgs-per-frame")
      msgs_per_frame = std::stoi(next());
    else if (a == "--threads")
      threads = std::stoi(next());
    else if (a == "--engine")
      engine = next();
  }
  if (iface.empty() || dst_mac_str.empty() ||
      (engine != "taskflow" && engine != "raw")) {
    fprintf(stderr,
            "usage: %s --iface IFACE --dst-mac MAC [--duration S] "
            "[--msgs-per-frame N] [--threads N] [--engine taskflow|raw]\n",
            argv[0]);
    return 1;
  }

  uint8_t dst[6], src[6];
  mac_from_str(dst_mac_str, dst);
  iface_mac(iface, src);
  const int ifindex = iface_index(iface);

  const uint16_t locate = 0;
  const char symbol[4] = {'T', 'E', 'S', 'T'};
  const char trader[4] = {'T', 'R', 'D', 'R'};

  std::vector<uint8_t> payload;
  for (int i = 0; i < msgs_per_frame; ++i) {
    auto add = build_add(
        locate, trader, i % 2, static_cast<uint16_t>(100 + (i % 500)), 100);
    payload.insert(payload.end(), add.begin(), add.end());
  }
  const std::vector<uint8_t> frame = build_frame(dst, src, payload);
  const std::vector<uint8_t> dir_frame =
      build_frame(dst, src, build_directory(locate, symbol));

  // Seed handshake: 1 directory frame before the real traffic - locate
  // table must be populated before any Add/Delete referencing it arrives.
  {
    int fd = socket(AF_PACKET, SOCK_RAW, htons(kEtherType));
    sockaddr_ll addr{};
    addr.sll_family = AF_PACKET;
    addr.sll_ifindex = ifindex;
    addr.sll_halen = 6;
    memcpy(addr.sll_addr, dst, 6);
    sendto(fd,
           dir_frame.data(),
           dir_frame.size(),
           0,
           reinterpret_cast<sockaddr*>(&addr),
           sizeof(addr));
    close(fd);
    usleep(50000);
  }

  const std::vector<int> quiet_cores = cputopo::pick_cpus(threads);
  std::atomic<bool> stop{false};

  auto worker = [&](int cpu) -> uint64_t {
    cputopo::pin_this_thread(cpu);
    int fd = socket(AF_PACKET, SOCK_RAW, htons(kEtherType));
    sockaddr_ll addr{};
    addr.sll_family = AF_PACKET;
    addr.sll_ifindex = ifindex;
    addr.sll_halen = 6;
    memcpy(addr.sll_addr, dst, 6);
    uint64_t sent = 0;
    while (!stop.load(std::memory_order_relaxed)) {
      sendto(fd,
             frame.data(),
             frame.size(),
             0,
             reinterpret_cast<sockaddr*>(&addr),
             sizeof(addr));
      ++sent;
    }
    close(fd);
    return sent;
  };

  uint64_t total_frames = 0;

  if (engine == "taskflow") {
    // Threads are long-lived (run for the whole `duration`), not
    // respawned per unit of work - unlike parallel_decode_bench.cpp's
    // fork-per-rep comparison, launch overhead here is a 1-time cost, so
    // raw std::thread and Taskflow's executor are expected to tie. See
    // PERFORMANCE.md for the measured numbers confirming that.
    tf::Executor executor(static_cast<size_t>(threads));
    std::vector<std::future<uint64_t>> futures;
    futures.reserve(static_cast<size_t>(threads));
    for (int t = 0; t < threads; ++t) {
      const int cpu = t < static_cast<int>(quiet_cores.size())
                          ? quiet_cores[static_cast<size_t>(t)]
                          : -1;
      futures.push_back(executor.async([&, cpu]() { return worker(cpu); }));
    }
    usleep(static_cast<useconds_t>(duration * 1e6));
    stop.store(true, std::memory_order_relaxed);
    for (auto& f : futures) total_frames += f.get();
  } else {
    std::vector<std::thread> pool;
    pool.reserve(static_cast<size_t>(threads));
    std::vector<uint64_t> counts(static_cast<size_t>(threads), 0);
    for (int t = 0; t < threads; ++t) {
      const int cpu = t < static_cast<int>(quiet_cores.size())
                          ? quiet_cores[static_cast<size_t>(t)]
                          : -1;
      pool.emplace_back(
          [&, t, cpu]() { counts[static_cast<size_t>(t)] = worker(cpu); });
    }
    usleep(static_cast<useconds_t>(duration * 1e6));
    stop.store(true, std::memory_order_relaxed);
    for (auto& th : pool) th.join();
    for (uint64_t c : counts) total_frames += c;
  }

  const uint64_t total_orders =
      total_frames * static_cast<uint64_t>(msgs_per_frame);
  fprintf(stderr,
          "sent %llu frames, %llu orders, %d msgs/frame, %d threads (%s), "
          "%.1f frames/s aggregate, EtherType 0x%04x, dst %s\n",
          static_cast<unsigned long long>(total_frames),
          static_cast<unsigned long long>(total_orders),
          msgs_per_frame,
          threads,
          engine.c_str(),
          static_cast<double>(total_frames) / duration,
          kEtherType,
          dst_mac_str.c_str());
  return 0;
}
