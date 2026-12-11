// Differential fuzz: every LevelIndex variant vs flat_scan on one random op stream.
// Per op: return id, executions, BestBid/BestAsk, DepthAt at the touched level and at random probes.
// Plus KeyIndex vs std::set (Max per op, FindTop vs upper_bound, block structure) and every TopSearch vs upper_bound.
// A SIGALRM watchdog re-armed per op turns a hang into a located failure.

#include <signal.h>
#include <unistd.h>

#include <algorithm>
#include <cstdio>
#include <cstring>
#include <memory>
#include <set>
#include <utility>
#include <vector>

#include "order_book.h"
#include "types.h"

namespace {

constexpr uint8_t BID = 0;
constexpr uint8_t ASK = 1;
constexpr uint32_t OP_COUNT = 300000;
constexpr uint32_t PROBE_COUNT = 4;

enum class Spread : uint8_t { narrow, medium, wide, count };

constexpr unsigned WATCHDOG_S = 10;

// where the watchdog reports a hang
volatile const char* g_where_name = "setup";
volatile uint64_t g_where_seed = 0;
volatile uint64_t g_where_op_idx = 0;

void onWatchdog(int) {
  dprintf(2, "  WATCHDOG: no progress for %us in %s seed=%llu op=%llu\n", WATCHDOG_S, const_cast<const char*>(g_where_name),
          static_cast<unsigned long long>(g_where_seed), static_cast<unsigned long long>(g_where_op_idx));
  _exit(2);
}

void armWatchdog(const char* name, uint64_t seed, uint64_t op_idx) {
  g_where_name = name;
  g_where_seed = seed;
  g_where_op_idx = op_idx;
  alarm(WATCHDOG_S);
}

struct Rng {
  uint64_t state;
  uint32_t Next() {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    return static_cast<uint32_t>(state >> 16);
  }
  uint32_t Below(uint32_t bound) { return Next() % bound; }
};

uint64_t g_digest = 0;
uint64_t g_exec_count = 0;

void mix(uint64_t value) { g_digest = (g_digest ^ value) * 0x100000001B3ull + 0x9E3779B97F4A7C15ull; }

bool preventSameTrader(const Field& incoming, const Field& resting) { return incoming == resting; }

t_price pickPrice(Rng& rng, Spread spread, uint8_t side) {
  constexpr t_price MID = 100000;
  constexpr uint32_t SPREAD_RANGE[] = {12, 600, 90000};
  const uint32_t range = SPREAD_RANGE[static_cast<size_t>(spread)];
  if (rng.Below(64) == 0) return 1 + rng.Below(OB::kMaxPrice - 1);
  const uint32_t offset = rng.Below(range);
  const bool cross = rng.Below(5) == 0;
  const bool above = (side == ASK) != cross;
  return above ? MID + offset : MID - offset;
}

t_order pickOrder(Rng& rng, Spread spread) {
  t_order order{};
  const uint32_t trader_idx = rng.Below(3);
  order.symbol = Field{'S', 'Y', 'M', ' '};
  order.trader = Field{'T', static_cast<char>('0' + trader_idx), ' ', ' '};
  order.side = static_cast<uint8_t>(rng.Below(2));
  order.price = pickPrice(rng, spread, order.side);
  order.size = 1 + rng.Below(rng.Below(8) == 0 ? 200 : 12);
  return order;
}

t_orderid pickCancelId(Rng& rng, t_orderid issued) {
  const uint32_t mode = rng.Below(10);
  if (mode < 5) return 1 + rng.Below(static_cast<uint32_t>(issued) + 1);
  if (mode < 8) return issued > 64 ? issued - rng.Below(64) : 1 + rng.Below(static_cast<uint32_t>(issued) + 1);
  return issued + 1 + rng.Below(50);
}

}  // namespace

void execution(t_execution exec) {
  ++g_exec_count;
  mix(exec.side);
  mix(exec.price);
  mix(exec.size);
  mix(static_cast<uint8_t>(exec.trader[0]) | (static_cast<uint8_t>(exec.trader[1]) << 8));
}

struct Snapshot {
  uint64_t exec_digest;
  uint64_t best_bid;
  uint64_t best_ask;
  uint64_t touched_depth[2];
  uint64_t probe_depth[PROBE_COUNT];
  uint8_t kind;
};

constexpr size_t SNAPSHOT_FIELD_COUNT = 5 + PROBE_COUNT;
constexpr const char* SNAPSHOT_FIELD_NAME[SNAPSHOT_FIELD_COUNT] = {"exec_digest",   "best_bid",      "best_ask",
                                                                    "touched_depth0", "touched_depth1", "probe_depth0",
                                                                    "probe_depth1", "probe_depth2", "probe_depth3"};
constexpr const char* KIND_NAME[] = {"reinit", "limit", "cancel"};

void snapshotFields(const Snapshot& snap, uint64_t (&out)[SNAPSHOT_FIELD_COUNT]) {
  out[0] = snap.exec_digest;
  out[1] = snap.best_bid;
  out[2] = snap.best_ask;
  out[3] = snap.touched_depth[0];
  out[4] = snap.touched_depth[1];
  for (uint32_t idx = 0; idx < PROBE_COUNT; ++idx) out[5 + idx] = snap.probe_depth[idx];
}

template <OB::LevelIndex c_index>
std::vector<Snapshot> runStream(uint64_t seed, Spread spread, bool self_trade) {
  using Book = OB::BasicOrderBook<c_index>;
  const char* name = OB::LEVEL_INDEX_RECIPE[size_t(c_index)].name;
  armWatchdog(name, seed, 0);
  Book::setSelfTradeCheck(self_trade ? preventSameTrader : nullptr);
  auto book = std::make_unique<Book>();
  book->initialize();
  Rng rng{seed * 0x9E3779B97F4A7C15ull + 1};
  std::vector<Snapshot> trace;
  trace.reserve(OP_COUNT);
  // order id -> {price, side} so a cancel probes the level it touched
  std::vector<std::pair<t_price, uint8_t>> level_of_id(OP_COUNT + 2);
  t_orderid issued = 0;

  for (uint32_t op_idx = 0; op_idx < OP_COUNT; ++op_idx) {
    armWatchdog(name, seed, op_idx);
    g_digest = 0;
    Snapshot snap{};
    t_price touched_price = 0;
    uint8_t touched_side = 0;
    const uint32_t kind = rng.Below(100);
    if (kind == 0 && rng.Below(40) == 0) {
      book->initialize();
      issued = 0;
    } else if (kind < 62) {
      const t_order order = pickOrder(rng, spread);
      issued = book->limit(order);
      mix(issued);
      snap.kind = 1;
      touched_price = order.price;
      touched_side = order.side;
      if (issued < level_of_id.size()) level_of_id[issued] = {order.price, order.side};
    } else {
      const t_orderid cancel_id = pickCancelId(rng, issued);
      book->cancel(cancel_id);
      snap.kind = 2;
      if (cancel_id < level_of_id.size()) {
        touched_price = level_of_id[cancel_id].first;
        touched_side = level_of_id[cancel_id].second;
      }
    }
    snap.exec_digest = g_digest;

    // probes
    snap.best_bid = book->BestBid();
    snap.best_ask = book->BestAsk();
    snap.touched_depth[0] = book->DepthAt(touched_price, touched_side);
    snap.touched_depth[1] = book->DepthAt(touched_price, touched_side ^ 1);
    for (uint32_t probe_idx = 0; probe_idx < PROBE_COUNT; ++probe_idx) {
      const t_price price = pickPrice(rng, spread, static_cast<uint8_t>(probe_idx & 1));
      snap.probe_depth[probe_idx] = book->DepthAt(price, static_cast<uint8_t>(probe_idx & 1));
    }
    trace.push_back(snap);
  }
  Book::setSelfTradeCheck(nullptr);
  alarm(0);
  return trace;
}

template <OB::LevelIndex c_index>
int compareVariant(uint64_t seed, Spread spread, bool self_trade, const std::vector<Snapshot>& reference) {
  const std::vector<Snapshot> trace = runStream<c_index>(seed, spread, self_trade);
  for (size_t op_idx = 0; op_idx < trace.size(); ++op_idx) {
    uint64_t want[SNAPSHOT_FIELD_COUNT];
    uint64_t got[SNAPSHOT_FIELD_COUNT];
    snapshotFields(reference[op_idx], want);
    snapshotFields(trace[op_idx], got);
    for (size_t field = 0; field < SNAPSHOT_FIELD_COUNT; ++field) {
      if (want[field] == got[field]) continue;
      std::printf("  FAIL %s seed=%llu spread=%d self_trade=%d op=%zu (%s) %s ref=%llu got=%llu\n",
                  OB::LEVEL_INDEX_RECIPE[size_t(c_index)].name, static_cast<unsigned long long>(seed),
                  static_cast<int>(spread), static_cast<int>(self_trade), op_idx, KIND_NAME[trace[op_idx].kind],
                  SNAPSHOT_FIELD_NAME[field], static_cast<unsigned long long>(want[field]),
                  static_cast<unsigned long long>(got[field]));
      return 1;
    }
  }
  return 0;
}

template <size_t... idx>
int compareAll(uint64_t seed, Spread spread, bool self_trade, const std::vector<Snapshot>& reference,
               std::index_sequence<idx...>) {
  return (compareVariant<static_cast<OB::LevelIndex>(idx + 1)>(seed, spread, self_trade, reference) + ...);
}

// ---- KeyIndex vs std::set ----

constexpr uint32_t KEY_OP_COUNT = 800000;
constexpr uint32_t KEY_PHASE_LEN = 100000;
constexpr uint32_t STRUCTURE_CHECK_PERIOD = 4096;

template <typename Index, typename = void>
struct HasTop : std::false_type {};
template <typename Index>
struct HasTop<Index, std::void_t<decltype(std::declval<const Index&>().FindTop(0u)), decltype(Index::BLOCK_SIZE)>>
    : std::true_type {};

// FindTop vs upper_bound over top_min, boundary probes around a random min
template <typename Index>
bool checkFindTop(const Index& index, Rng& rng, uint32_t key, const char* name, uint32_t op_idx) {
  uint32_t probes[4] = {key, 1 + rng.Below(OB::kMaxPrice - 1), 0, 0};
  if (index.block_count != 0) {
    const uint32_t min = index.top_min[rng.Below(index.block_count)];
    probes[2] = min;
    probes[3] = min - 1;
  }
  for (const uint32_t probe : probes) {
    if (index.block_count == 0) return true;
    const uint32_t le_count =
        static_cast<uint32_t>(std::upper_bound(index.top_min, index.top_min + index.block_count, probe) - index.top_min);
    const uint32_t want = le_count == 0 ? 0 : le_count - 1;
    const uint32_t got = index.FindTop(probe);
    if (want == got) continue;
    std::printf("  FAIL %s keyindex op=%u FindTop(%u) ref=%u got=%u block_count=%u\n", name, op_idx, probe, want, got,
                index.block_count);
    return false;
  }
  return true;
}

// top sorted, blocks sorted + EMPTY padded, mins match, union == ref
template <typename Index>
bool checkStructure(const Index& index, const std::set<uint32_t>& ref, const char* name, uint32_t op_idx) {
  auto it = ref.begin();
  for (uint32_t top_idx = 0; top_idx < index.block_count; ++top_idx) {
    const auto& block = index.blocks[index.top_slot[top_idx]];
    bool ok = block.count > 0 && block.count <= Index::BLOCK_SIZE && index.top_min[top_idx] == block.keys[0];
    if (top_idx + 1 < index.block_count) ok = ok && index.top_min[top_idx] < index.top_min[top_idx + 1];
    for (uint32_t pos = 0; ok && pos < Index::BLOCK_SIZE; ++pos) {
      if (pos >= block.count) {
        ok = block.keys[pos] == Index::EMPTY;
      } else {
        ok = it != ref.end() && block.keys[pos] == *it;
        if (ok) ++it;
      }
    }
    if (ok) continue;
    std::printf("  FAIL %s keyindex op=%u structure broken at top_idx=%u block_count=%u\n", name, op_idx, top_idx,
                index.block_count);
    return false;
  }
  for (uint32_t top_idx = index.block_count; top_idx < Index::TOP_CAPACITY; ++top_idx) {
    if (index.top_min[top_idx] == Index::EMPTY) continue;
    std::printf("  FAIL %s keyindex op=%u top_min[%u] not EMPTY past block_count=%u\n", name, op_idx, top_idx,
                index.block_count);
    return false;
  }
  if (it == ref.end()) return true;
  std::printf("  FAIL %s keyindex op=%u blocks hold fewer keys than reference\n", name, op_idx);
  return false;
}

template <OB::LevelIndex c_index>
int fuzzKeyIndex(uint64_t seed) {
  using Index = OB::KeyIndex<c_index>;
  const char* name = OB::LEVEL_INDEX_RECIPE[size_t(c_index)].name;
  auto index = std::make_unique<Index>();
  index->Reset();
  Rng rng{seed * 0xD1B54A32D192ED03ull + 7};
  std::set<uint32_t> ref;
  std::vector<uint32_t> present;
  std::vector<int32_t> present_idx(OB::kNumPricePoints, -1);
  size_t max_size = 0;
  uint32_t max_block_count = 0;
  // key pattern per seed: full range, clustered window, skewed toward the top
  const uint32_t pattern = static_cast<uint32_t>(seed % 3);
  const uint32_t window_low = 1 + rng.Below(OB::kMaxPrice - 40001);

  auto pickKey = [&]() -> uint32_t {
    // usable keys: [1, kMaxPrice - 1]
    if (pattern == 0) return 1 + rng.Below(OB::kMaxPrice - 1);
    if (pattern == 1) return window_low + rng.Below(40000);
    const uint32_t depth = rng.Below(rng.Below(8) == 0 ? OB::kMaxPrice - 2 : 4000);
    return OB::kMaxPrice - 1 - depth;
  };

  for (uint32_t op_idx = 0; op_idx < KEY_OP_COUNT; ++op_idx) {
    armWatchdog(name, seed, op_idx);
    const uint32_t phase = (op_idx / KEY_PHASE_LEN) % 4;
    const uint32_t insert_percent = phase == 0 ? 95 : phase == 2 ? 15 : 50;
    const bool want_insert = rng.Below(100) < insert_percent || present.empty();
    uint32_t key = pickKey();
    if (!want_insert) key = present[rng.Below(static_cast<uint32_t>(present.size()))];
    if (want_insert && present_idx[key] >= 0) continue;

    if constexpr (HasTop<Index>::value) {
      if (!checkFindTop(*index, rng, key, name, op_idx)) return 1;
    }

    if (want_insert) {
      index->Insert(key);
      ref.insert(key);
      present_idx[key] = static_cast<int32_t>(present.size());
      present.push_back(key);
    } else {
      index->Erase(key);
      ref.erase(key);
      const int32_t slot = present_idx[key];
      present[slot] = present.back();
      present_idx[present[slot]] = slot;
      present.pop_back();
      present_idx[key] = -1;
    }

    max_size = std::max(max_size, ref.size());
    if constexpr (HasTop<Index>::value) max_block_count = std::max(max_block_count, index->block_count);
    const uint32_t want_max = ref.empty() ? 0 : *ref.rbegin();
    if (index->Max() != want_max) {
      std::printf("  FAIL %s keyindex seed=%llu op=%u %s(%u) Max ref=%u got=%u size=%zu\n", name,
                  static_cast<unsigned long long>(seed), op_idx, want_insert ? "Insert" : "Erase", key, want_max,
                  index->Max(), ref.size());
      return 1;
    }
    if constexpr (HasTop<Index>::value) {
      if ((op_idx % STRUCTURE_CHECK_PERIOD) == 0 && !checkStructure(*index, ref, name, op_idx)) return 1;
    }
  }
  if constexpr (HasTop<Index>::value) {
    if (!checkStructure(*index, ref, name, KEY_OP_COUNT)) return 1;
    std::printf("  keyindex %s seed=%llu pattern=%u max_size=%zu max_block_count=%u\n", name,
                static_cast<unsigned long long>(seed), pattern, max_size, max_block_count);
  }
  alarm(0);
  return 0;
}

template <size_t... idx>
int fuzzKeyIndexAll(uint64_t seed, std::index_sequence<idx...>) {
  return (fuzzKeyIndex<static_cast<OB::LevelIndex>(idx + 1)>(seed) + ...);
}

// ---- TopSearch vs upper_bound ----

constexpr uint32_t TOP_CAPACITY = 65536;
constexpr uint32_t TOP_KEY_RANGE = 1u << 18;

struct TopFixture {
  alignas(64) uint32_t sorted[TOP_CAPACITY];
  uint32_t count;
};

uint32_t refFind(const TopFixture& fix, uint32_t key) {
  const uint32_t le_count = static_cast<uint32_t>(std::upper_bound(fix.sorted, fix.sorted + fix.count, key) - fix.sorted);
  return le_count == 0 ? 0 : le_count - 1;
}

template <OB::TopSearch c_top, typename Tree>
bool checkFind(const Tree& tree, const TopFixture& fix, uint32_t key, const char* phase) {
  const uint32_t want = refFind(fix, key);
  const uint32_t got = tree.Find(fix.sorted, key);
  if (want == got) return true;
  std::printf("  FAIL top %s N=%u %s Find(%u) ref=%u got=%u\n", OB::TOP_SEARCH_RECIPE[size_t(c_top)].name, fix.count,
              phase, key, want, got);
  return false;
}

template <OB::TopSearch c_top>
int fuzzTopSearch() {
  using Tree = OB::TopTree<c_top, TOP_CAPACITY>;
  auto tree = std::make_unique<Tree>();
  auto fix = std::make_unique<TopFixture>();
  Rng rng{0xC0FFEEull * (uint64_t(c_top) + 1)};
  std::vector<uint32_t> sizes;
  for (uint32_t count = 1; count <= 300; ++count) sizes.push_back(count);
  for (const uint32_t count : {511u, 512u, 513u, 1000u, 1023u, 1024u, 1025u, 2047u, 2048u, 2049u, 4095u, 4096u, 4097u,
                               5000u, 16383u, 16384u, 16385u, 32768u, 32784u, 65535u, 65536u})
    sizes.push_back(count);

  for (const uint32_t count : sizes) {
    armWatchdog(OB::TOP_SEARCH_RECIPE[size_t(c_top)].name, count, 0);
    std::set<uint32_t> keys;
    while (keys.size() < count) keys.insert(1 + rng.Below(TOP_KEY_RANGE - 2));
    std::fill(fix->sorted, fix->sorted + TOP_CAPACITY, OB::TOP_EMPTY);
    std::copy(keys.begin(), keys.end(), fix->sorted);
    fix->count = count;
    tree->Build(fix->sorted, count);

    // every key and its neighbours when small, sample otherwise
    const uint32_t full_limit = 400;
    for (uint32_t rank = 0; rank < count && count <= full_limit; ++rank) {
      for (const uint32_t delta : {0u, 1u, UINT32_MAX})
        if (!checkFind<c_top>(*tree, *fix, fix->sorted[rank] + delta, "build")) return 1;
    }
    for (uint32_t probe = 0; probe < 3000; ++probe) {
      const uint32_t key = probe % 3 == 0 ? rng.Below(TOP_KEY_RANGE) : fix->sorted[rng.Below(count)] + (probe % 3 - 1);
      if (!checkFind<c_top>(*tree, *fix, key, "build")) return 1;
    }
    if (!checkFind<c_top>(*tree, *fix, 0, "build") || !checkFind<c_top>(*tree, *fix, TOP_KEY_RANGE, "build")) return 1;

    // order preserving key change at a random rank
    for (uint32_t change = 0; change < 60; ++change) {
      const uint32_t rank = (change % 4 == 0) ? 0 : (change % 4 == 1) ? count - 1 : rng.Below(count);
      const uint32_t low = rank == 0 ? 1 : fix->sorted[rank - 1] + 1;
      const uint32_t high = rank + 1 == count ? TOP_KEY_RANGE : fix->sorted[rank + 1];
      if (low >= high) continue;
      const uint32_t old_key = fix->sorted[rank];
      const uint32_t new_key = low + rng.Below(high - low);
      fix->sorted[rank] = new_key;
      tree->SetMin(rank, new_key);
      for (const uint32_t key : {old_key, new_key, new_key - 1, new_key + 1, rng.Below(TOP_KEY_RANGE)})
        if (!checkFind<c_top>(*tree, *fix, key, "set_min")) return 1;
      if (rank + 1 < count && !checkFind<c_top>(*tree, *fix, fix->sorted[rank + 1], "set_min")) return 1;
      if (rank > 0 && !checkFind<c_top>(*tree, *fix, fix->sorted[rank - 1], "set_min")) return 1;
    }
    for (uint32_t probe = 0; probe < 1000; ++probe) {
      if (!checkFind<c_top>(*tree, *fix, fix->sorted[rng.Below(count)] + (probe & 1), "set_min_after")) return 1;
    }
  }
  alarm(0);
  std::printf("  top %s: %zu sizes ok\n", OB::TOP_SEARCH_RECIPE[size_t(c_top)].name, sizes.size());
  return 0;
}

template <size_t... idx>
int fuzzTopSearchAll(std::index_sequence<idx...>) {
  return (fuzzTopSearch<static_cast<OB::TopSearch>(idx)>() + ...);
}

// --book-only: skip the index level stages, run the book streams alone
int main(int argc, char** argv) {
  const bool book_only = argc > 1 && std::strcmp(argv[1], "--book-only") == 0;
  struct sigaction action{};
  action.sa_handler = onWatchdog;
  sigaction(SIGALRM, &action, nullptr);

  int failures = book_only ? 0 : fuzzTopSearchAll(std::make_index_sequence<size_t(OB::TopSearch::count)>{});
  for (uint64_t seed = 1; seed <= 3 && !book_only; ++seed)
    failures += fuzzKeyIndexAll(seed, std::make_index_sequence<size_t(OB::LevelIndex::count) - 1>{});
  // a broken index is UB in the book (ASSUME), stop before it crashes the stream
  if (failures != 0) {
    std::printf("%d failure(s), book streams skipped\n", failures);
    return 1;
  }

  for (uint64_t seed = 1; seed <= 6; ++seed) {
    for (uint8_t spread_idx = 0; spread_idx < static_cast<uint8_t>(Spread::count); ++spread_idx) {
      const Spread spread = static_cast<Spread>(spread_idx);
      const bool self_trade = (seed & 1) != 0;
      const std::vector<Snapshot> reference = runStream<OB::LevelIndex::flat_scan>(seed, spread, self_trade);
      failures += compareAll(seed, spread, self_trade, reference,
                             std::make_index_sequence<size_t(OB::LevelIndex::count) - 1>{});
      std::printf("  seed=%llu spread=%d self_trade=%d done, %llu execution calls total\n",
                  static_cast<unsigned long long>(seed), static_cast<int>(spread), static_cast<int>(self_trade),
                  static_cast<unsigned long long>(g_exec_count));
    }
  }
  std::printf(failures == 0 ? "PASS\n" : "%d failure(s)\n", failures);
  return failures == 0 ? 0 : 1;
}
