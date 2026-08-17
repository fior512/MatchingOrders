#pragma once

// ---------------------------------------------------------------------------
// CPU selection.
//
// Where a hot thread lands matters more than most code changes: pinning to
// CPU 0 (the default target for unbound IRQs on most Linux boxes) or to the
// SMT sibling of a busy interrupt handler stalls the thread through no fault
// of its own. Rank physical cores by device-interrupt load from
// /proc/interrupts and hand out the quietest ones, one thread per physical
// core (SMT siblings share execution units and L2, so two threads on the
// same physical core do not scale independently).
//
// Shared by score.cpp (producer/consumer placement) and shard.h (one shard
// worker per physical core) so there is exactly one implementation of "which
// core is quiet" in the tree.
// ---------------------------------------------------------------------------

#ifndef __MACH__

#include <algorithm>
#include <cctype>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <utility>
#include <vector>

#include <unistd.h>

namespace cputopo {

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
    if (!isdigit(static_cast<unsigned char>(*p))) continue; /* not a device IRQ */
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
  snprintf(path, sizeof(path),
           "/sys/devices/system/cpu/cpu%d/topology/core_id", cpu);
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
    if (core_first_cpu.find(core) == core_first_cpu.end()) core_first_cpu[core] = c;
  }

  std::vector<std::pair<unsigned long long, int>> ranked;
  ranked.reserve(core_irqs.size());
  for (const auto& kv : core_irqs) {
    if (core_first_cpu[kv.first] == 0) continue; /* never hand out CPU 0's core */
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
