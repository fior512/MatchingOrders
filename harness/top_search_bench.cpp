// Microbench: every TopSearch structure over a sorted uint32 array, N sweep.
// Per (variant, N, dist): throughput ns/query, dependent latency ns/query; per (variant, N): Build ns, SetMin ns.
// usage: top_search_bench [cpu] [rep_count]

#include <sched.h>

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <utility>
#include <vector>

#include "top_search.h"

namespace {

using OB::TopSearch;
using OB::TOP_EMPTY;

constexpr uint32_t CAPACITY = 65536;
constexpr uint32_t QUERY_COUNT = 1u << 16;
constexpr uint32_t PASS_COUNT = 16;
constexpr uint32_t KEY_RANGE = 1u << 18;
constexpr double SKEW_ALPHA = 2.23;
constexpr uint32_t N_SWEEP[] = {16, 64, 256, 1024, 4096, 16384, 65536};
constexpr size_t N_COUNT = sizeof(N_SWEEP) / sizeof(N_SWEEP[0]);
enum class Dist : uint8_t { uniform, skewed, count };
constexpr const char* DIST_NAME[] = {"uniform", "skewed"};
constexpr size_t VARIANT_COUNT = size_t(TopSearch::count);

struct Rng {
  uint64_t state;
  uint32_t Next() {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    return static_cast<uint32_t>(state >> 16);
  }
};

struct Result {
  double throughput_ns[size_t(Dist::count)];
  double latency_ns[size_t(Dist::count)];
  double build_ns;
  double set_min_ns;
};

Result g_result[VARIANT_COUNT][N_COUNT];

struct Workload {
  alignas(64) uint32_t sorted[CAPACITY];
  std::vector<uint32_t> queries[size_t(Dist::count)];
};

void sink(uint64_t value) { asm volatile("" : : "r"(value) : "memory"); }
uint32_t launder(uint32_t value) {
  asm volatile("" : "+r"(value));
  return value;
}

void fillWorkload(Workload& work, uint32_t count, uint64_t seed) {
  Rng rng{seed * 0x9E3779B97F4A7C15ull + 1};
  std::vector<bool> used(KEY_RANGE);
  std::vector<uint32_t> keys;
  keys.reserve(count);
  while (keys.size() < count) {
    const uint32_t key = 1 + rng.Next() % (KEY_RANGE - 2);
    if (used[key]) continue;
    used[key] = true;
    keys.push_back(key);
  }
  std::sort(keys.begin(), keys.end());
  std::fill(work.sorted, work.sorted + CAPACITY, TOP_EMPTY);
  std::copy(keys.begin(), keys.end(), work.sorted);

  work.queries[size_t(Dist::uniform)].resize(QUERY_COUNT);
  work.queries[size_t(Dist::skewed)].resize(QUERY_COUNT);
  for (uint32_t idx = 0; idx < QUERY_COUNT; ++idx) {
    work.queries[size_t(Dist::uniform)][idx] = rng.Next() % KEY_RANGE;
    // pareto tail from the max, rank distance r >= 0
    const double unit = (rng.Next() + 0.5) / 4294967296.0;
    const double distance = std::floor(std::pow(1.0 - unit, -1.0 / (SKEW_ALPHA - 1.0))) - 1.0;
    const uint32_t rank = distance >= count - 1 ? 0 : count - 1 - static_cast<uint32_t>(distance);
    work.queries[size_t(Dist::skewed)][idx] = keys[rank] + (rng.Next() & 1);
  }
}

uint32_t refFind(const uint32_t* sorted, uint32_t count, uint32_t key) {
  const uint32_t le_count = static_cast<uint32_t>(std::upper_bound(sorted, sorted + count, key) - sorted);
  return le_count - (le_count != 0);
}

double medianOf(std::vector<double>& values) {
  std::sort(values.begin(), values.end());
  return values[values.size() / 2];
}

double nowNs() {
  return std::chrono::duration<double, std::nano>(std::chrono::steady_clock::now().time_since_epoch()).count();
}

template <typename Tree>
double throughputNs(const Tree& tree, const uint32_t* sorted, const std::vector<uint32_t>& queries, uint32_t rep_count) {
  std::vector<double> reps;
  for (uint32_t rep = 0; rep < rep_count + 1; ++rep) {
    uint64_t acc = 0;
    const double begin = nowNs();
    for (uint32_t pass = 0; pass < PASS_COUNT; ++pass)
      for (uint32_t idx = 0; idx < QUERY_COUNT; ++idx) acc += tree.Find(sorted, queries[idx]);
    const double end = nowNs();
    sink(acc);
    if (rep != 0) reps.push_back((end - begin) / (double(PASS_COUNT) * QUERY_COUNT));
  }
  return medianOf(reps);
}

// next key = query + (previous result >> 31): always +0, but data dependent
template <typename Tree>
double latencyNs(const Tree& tree, const uint32_t* sorted, const std::vector<uint32_t>& queries, uint32_t rep_count) {
  std::vector<double> reps;
  for (uint32_t rep = 0; rep < rep_count + 1; ++rep) {
    uint32_t prev = 0;
    const double begin = nowNs();
    for (uint32_t pass = 0; pass < PASS_COUNT; ++pass)
      for (uint32_t idx = 0; idx < QUERY_COUNT; ++idx) prev = tree.Find(sorted, queries[idx] + (launder(prev) >> 31));
    const double end = nowNs();
    sink(prev);
    if (rep != 0) reps.push_back((end - begin) / (double(PASS_COUNT) * QUERY_COUNT));
  }
  return medianOf(reps);
}

template <typename Tree>
double buildNs(Tree& tree, const uint32_t* sorted, uint32_t count, uint32_t rep_count) {
  const uint32_t loop_count = std::max<uint32_t>(4, (1u << 18) / count);
  std::vector<double> reps;
  for (uint32_t rep = 0; rep < rep_count + 1; ++rep) {
    const double begin = nowNs();
    for (uint32_t loop = 0; loop < loop_count; ++loop) {
      tree.Build(sorted, count);
      asm volatile("" : : "r"(&tree) : "memory");
    }
    const double end = nowNs();
    if (rep != 0) reps.push_back((end - begin) / loop_count);
  }
  return medianOf(reps);
}

// overwrite a min with itself at random ranks: same store path as an order preserving min change
template <typename Tree>
double setMinNs(Tree& tree, const uint32_t* sorted, uint32_t count, uint32_t rep_count) {
  Rng rng{12345};
  std::vector<uint32_t> ranks(QUERY_COUNT);
  for (uint32_t& rank : ranks) rank = rng.Next() % count;
  std::vector<double> reps;
  for (uint32_t rep = 0; rep < rep_count + 1; ++rep) {
    const double begin = nowNs();
    for (uint32_t idx = 0; idx < QUERY_COUNT; ++idx) {
      tree.SetMin(ranks[idx], sorted[ranks[idx]]);
      asm volatile("" : : "r"(&tree) : "memory");
    }
    const double end = nowNs();
    if (rep != 0) reps.push_back((end - begin) / QUERY_COUNT);
  }
  return medianOf(reps);
}

template <TopSearch c_top>
void runVariant(Workload* const* works, uint32_t rep_count) {
  auto tree = std::make_unique<OB::TopTree<c_top, CAPACITY>>();
  for (size_t n_idx = 0; n_idx < N_COUNT; ++n_idx) {
    const uint32_t count = N_SWEEP[n_idx];
    const Workload& work = *works[n_idx];
    tree->Build(work.sorted, count);
    Result& result = g_result[size_t(c_top)][n_idx];

    // check against upper_bound
    for (size_t dist = 0; dist < size_t(Dist::count); ++dist) {
      for (uint32_t key : work.queries[dist]) {
        if (tree->Find(work.sorted, key) == refFind(work.sorted, count, key)) continue;
        std::fprintf(stderr, "MISMATCH %s N=%u dist=%s key=%u\n", OB::TOP_SEARCH_RECIPE[size_t(c_top)].name, count,
                     DIST_NAME[dist], key);
        std::exit(1);
      }
    }

    for (size_t dist = 0; dist < size_t(Dist::count); ++dist) {
      result.throughput_ns[dist] = throughputNs(*tree, work.sorted, work.queries[dist], rep_count);
      result.latency_ns[dist] = latencyNs(*tree, work.sorted, work.queries[dist], rep_count);
    }
    result.build_ns = buildNs(*tree, work.sorted, count, rep_count);
    result.set_min_ns = setMinNs(*tree, work.sorted, count, rep_count);
    tree->Build(work.sorted, count);
  }
}

template <size_t... idx>
void runAll(Workload* const* works, uint32_t rep_count, std::index_sequence<idx...>) {
  (runVariant<static_cast<TopSearch>(idx)>(works, rep_count), ...);
}

void printTable(const char* title, double Result::*scalar, const double (Result::*array)[size_t(Dist::count)], int dist) {
  std::printf("== %s\n%-20s", title, "variant");
  for (size_t n_idx = 0; n_idx < N_COUNT; ++n_idx) std::printf(" %9u", N_SWEEP[n_idx]);
  std::printf("\n");
  for (size_t variant = 0; variant < VARIANT_COUNT; ++variant) {
    std::printf("%-20s", OB::TOP_SEARCH_RECIPE[variant].name);
    for (size_t n_idx = 0; n_idx < N_COUNT; ++n_idx) {
      const Result& result = g_result[variant][n_idx];
      std::printf(" %9.2f", array ? (result.*array)[dist] : result.*scalar);
    }
    std::printf("\n");
  }
}

}  // namespace

int main(int argc, char** argv) {
  const int cpu = argc > 1 ? std::atoi(argv[1]) : 2;
  const uint32_t rep_count = argc > 2 ? static_cast<uint32_t>(std::atoi(argv[2])) : 7;
  cpu_set_t set;
  CPU_ZERO(&set);
  CPU_SET(cpu, &set);
  if (sched_setaffinity(0, sizeof(set), &set) != 0) {
    std::fprintf(stderr, "sched_setaffinity(%d) failed\n", cpu);
    return 1;
  }

  std::vector<std::unique_ptr<Workload>> owned;
  std::vector<Workload*> works;
  for (size_t n_idx = 0; n_idx < N_COUNT; ++n_idx) {
    owned.push_back(std::make_unique<Workload>());
    fillWorkload(*owned.back(), N_SWEEP[n_idx], n_idx + 1);
    works.push_back(owned.back().get());
  }

  std::printf("top_search_bench cpu=%d reps=%u queries/pass=%u passes=%u key_range=%u skew_alpha=%.2f\n", cpu, rep_count,
              QUERY_COUNT, PASS_COUNT, KEY_RANGE, SKEW_ALPHA);
  runAll(works.data(), rep_count, std::make_index_sequence<VARIANT_COUNT>{});

  for (int dist = 0; dist < int(Dist::count); ++dist) {
    char title[96];
    std::snprintf(title, sizeof(title), "throughput ns/query dist=%s (columns N)", DIST_NAME[dist]);
    printTable(title, nullptr, &Result::throughput_ns, dist);
    std::snprintf(title, sizeof(title), "latency ns/query dist=%s (columns N)", DIST_NAME[dist]);
    printTable(title, nullptr, &Result::latency_ns, dist);
  }
  printTable("build ns (columns N)", &Result::build_ns, nullptr, 0);
  printTable("set_min ns (columns N)", &Result::set_min_ns, nullptr, 0);
  return 0;
}
