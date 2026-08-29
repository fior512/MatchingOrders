#pragma once

// CPU selection: rank physical cores by IRQ load, hand out quietest first.
// Pinning to CPU 0 (default IRQ target) or an SMT sibling of a busy IRQ
// core stalls the thread for free. 1 thread per physical core: SMT
// siblings share L2/execution units, don't scale independently.
// Shared by score.cpp and shard.h so "which core is quiet" has 1 impl.

#ifndef __MACH__

  #include <pthread.h>
  #include <sched.h>
  #include <unistd.h>

  #include <algorithm>
  #include <cctype>
  #include <cstdio>
  #include <cstdlib>
  #include <map>
  #include <thread>
  #include <utility>
  #include <vector>

namespace cputopo {

/* CPU-level spin-wait hint (x86 PAUSE), not std::this_thread::yield().
   yield() is a real syscall (sched_yield()) - measured under
   gateway.cpp's real TCP load (strace -c): 22-23% of total syscall time,
   ~400K calls in a 3s run, from shard.h's worker idling between sparse
   order arrivals (bench_sharded's saturated-replay mode rarely hits this
   path, since its lane is always full; a live gateway's bursty, sparse
   traffic hits it constantly). PAUSE stays in userspace - no kernel
   entry, hyperthread-friendly (signals the sibling thread this core is
   spin-waiting), the standard idiom lock-free queues (moodycamel, Folly)
   use for a busy-poll loop instead of yielding every iteration. */
inline void spin_pause() {
  #if defined(__x86_64__) || defined(__i386__)
  __builtin_ia32_pause();
  #else
  std::this_thread::yield();
  #endif
}

/* Pin the calling thread to one logical cpu. No-op if cpu < 0 (used
   throughout as the "let the scheduler decide" sentinel when pick_cpus()
   ran out of quiet cores). Shared by shard.h's worker threads and
   bench_sharded.cpp's producer threads so pinning logic lives in one
   place. */
inline void pin_this_thread(int cpu) {
  if (cpu < 0) return;
  cpu_set_t set;
  CPU_ZERO(&set);
  CPU_SET(cpu, &set);
  pthread_setaffinity_np(pthread_self(), sizeof(set), &set);
}

/* Opt-in SCHED_FIFO for the calling thread, priority 50 (mid-range: leaves
   headroom above and below for anything else that might need FIFO on this
   box). Gated by QC_RT=1: SCHED_FIFO threads that spin (every shard worker
   and producer here does) can starve the rest of the box if left on by
   default, and requires RLIMIT_RTPRIO > 0 (see PERFORMANCE.md item 1). */
inline void maybe_set_realtime() {
  const char* rt = getenv("QC_RT");
  if (rt == nullptr || atoi(rt) != 1) return;
  sched_param sp{};
  sp.sched_priority = 50;
  pthread_setschedparam(pthread_self(), SCHED_FIFO, &sp);
}

/* Total device-interrupt count per logical CPU, from /proc/interrupts.
   Timer/IPI rows (LOC, RES, CAL, TLB, ...) have non-numeric ids and are
   skipped: they follow the workload rather than pinning it down. */
inline std::vector<unsigned long long> irqs_per_cpu(int ncpu) {
  std::vector<unsigned long long> counts(ncpu, 0);
  FILE* f = fopen("/proc/interrupts", "r");
  if (f == nullptr) return counts;
  char line[8192];
  if (fgets(line, sizeof(line), f) == nullptr) { /* header */
    fclose(f);
    return counts;
  }
  while (fgets(line, sizeof(line), f) != nullptr) {
    char* p = line;
    while (*p == ' ') ++p;
    if (!isdigit(static_cast<unsigned char>(*p)))
      continue; /* not a device IRQ */
    while (*p != ':' && *p != '\0') ++p;
    if (*p == '\0') continue;
    ++p;
    for (int c = 0; c < ncpu; ++c) {
      counts[c] += strtoull(p, &p, 10);
    }
  }
  fclose(f);
  return counts;
}

/* Physical core id ("core_id" within a socket) for a logical CPU, or the cpu
   itself when topology is unavailable. */
inline int core_of(int cpu) {
  char path[128];
  snprintf(path,
           sizeof(path),
           "/sys/devices/system/cpu/cpu%d/topology/core_id",
           cpu);
  FILE* f = fopen(path, "r");
  if (f == nullptr) return cpu;
  int core = cpu;
  if (fscanf(f, "%d", &core) != 1) core = cpu;
  fclose(f);
  return core;
}

/* Physical cores ranked quietest-first by summed device-interrupt load
   (SMT siblings folded together), excluding whichever core owns CPU 0.
   Each entry is (irq_count, first logical cpu of that physical core). */
inline std::vector<std::pair<unsigned long long, int>> ranked_quiet_cores() {
  const int ncpu = static_cast<int>(sysconf(_SC_NPROCESSORS_ONLN));
  const std::vector<unsigned long long> irqs = irqs_per_cpu(ncpu);

  std::map<int, unsigned long long> core_irqs;
  std::map<int, int> core_first_cpu;
  for (int c = 0; c < ncpu; ++c) {
    const int core = core_of(c);
    core_irqs[core] += irqs[c];
    if (core_first_cpu.find(core) == core_first_cpu.end())
      core_first_cpu[core] = c;
  }

  std::vector<std::pair<unsigned long long, int>> ranked;
  ranked.reserve(core_irqs.size());
  for (const auto& kv : core_irqs) {
    if (core_first_cpu[kv.first] == 0)
      continue; /* never hand out CPU 0's core */
    ranked.push_back(std::make_pair(kv.second, core_first_cpu[kv.first]));
  }
  std::sort(ranked.begin(), ranked.end());
  return ranked;
}

/* Pick the `rank`-th quietest physical core (0 = quietest) and return one of
   its logical CPUs. Honors an environment override. */
inline int pick_cpu(const char* env, int rank) {
  const char* override_cpu = getenv(env);
  if (override_cpu != nullptr) return atoi(override_cpu);

  const auto ranked = ranked_quiet_cores();
  if (ranked.empty()) return rank;
  const int idx = rank < static_cast<int>(ranked.size()) ? rank : 0;
  return ranked[idx].second;
}

/* The `n` quietest distinct physical cores' first logical CPU, in ascending
   IRQ-load order. Fewer than `n` entries if the box doesn't have that many
   physical cores (minus the one reserved for CPU 0's core). No env override:
   used for pinning a whole pool of shard threads, not a single thread. */
inline std::vector<int> pick_cpus(int n) {
  const auto ranked = ranked_quiet_cores();
  std::vector<int> cpus;
  cpus.reserve(n);
  for (int i = 0; i < n && i < static_cast<int>(ranked.size()); ++i) {
    cpus.push_back(ranked[i].second);
  }
  return cpus;
}

}  // namespace cputopo


#endif  // __MACH__
