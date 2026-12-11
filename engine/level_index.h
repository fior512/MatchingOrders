#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <set>

#include "assume.h"
#include "constants.h"
#include "top_search.h"

namespace OB {

enum class Side : uint8_t { bid, ask };

enum class LevelIndex : uint8_t {
  flat_scan,
  bitmap3,
  sorted_vector,
  root_range,
  rbtree,
  root_eytzinger,
  root_eytzinger_prefetch,
  root_tern_global,
  root_tern_subtree,
  root_tern_global_branchy,
  root_stree16,
  count
};

// implicit: empty level = head == 0, found by scanning.
// tracked: live count per level, index holds exactly the live levels.
enum class Membership : uint8_t { implicit, tracked };

struct LevelIndexRecipe {
  const char* name;
  Membership membership;
};

inline constexpr std::array<LevelIndexRecipe, size_t(LevelIndex::count)> LEVEL_INDEX_RECIPE = {{
    {"flat_scan",     Membership::implicit},
    {"bitmap3",       Membership::tracked},
    {"sorted_vector", Membership::tracked},
    {"root_range",    Membership::tracked},
    {"rbtree",        Membership::tracked},
    {"root_eytzinger",           Membership::tracked},
    {"root_eytzinger_prefetch",  Membership::tracked},
    {"root_tern_global",         Membership::tracked},
    {"root_tern_subtree",        Membership::tracked},
    {"root_tern_global_branchy", Membership::tracked},
    {"root_stree16",             Membership::tracked},
}};

// Key space: best level = largest key, for both sides. Key 0 = "no level".
//   bid: key = price        (best = highest price)
//   ask: key = kMaxPrice - price (best = lowest price)
// Involution: KeyOf also maps key -> price.
template <Side c_side>
constexpr uint32_t KeyOf(uint32_t value) {
  return c_side == Side::bid ? value : kMaxPrice - value;
}

// Every KeyIndex<c>: Reset(), Insert(key), Erase(key), Max(), Next<c_side>(levels, limit_key).
// Next -> largest key, caller crosses iff Next >= limit_key.

template <LevelIndex c_index>
struct KeyIndex;

template <typename Derived>
struct ExactNext {
  template <Side c_side, typename Level>
  uint32_t Next(const Level*, uint32_t) const {
    return static_cast<const Derived*>(this)->Max();
  }
};

// Upper bound `best_key` walks down tick by tick over empty levels.
template <>
struct KeyIndex<LevelIndex::flat_scan> {
  uint32_t best_key;

  void Reset() { best_key = 0; }
  void Insert(uint32_t key) { best_key = key > best_key ? key : best_key; }
  void Erase(uint32_t) {}
  uint32_t Max() const { return best_key; }

  template <Side c_side, typename Level>
  uint32_t Next(const Level* levels, uint32_t limit_key) {
    uint32_t key = best_key;
    while (key >= limit_key && levels[KeyOf<c_side>(key)].head == 0) --key;
    best_key = key;
    return key;
  }
};

// key (18 bits) = [l2 bit: 17..12][l1 bit: 11..6][l0 bit: 5..0]
//   l2       : 1 word,    bit = key >> 12
//   l1[64]   : word = key >> 12, bit = (key >> 6) & 63
//   l0[4096] : word = key >> 6,  bit = key & 63
// Max: 3 dependent loads, 3 lzcnt.
template <>
struct KeyIndex<LevelIndex::bitmap3> : ExactNext<KeyIndex<LevelIndex::bitmap3>> {
  static_assert(kNumPricePoints == 64u * 64u * 64u, "3 levels of 64 bits");

  uint64_t l2;
  uint64_t l1[64];
  uint64_t l0[4096];

  static uint32_t HighBit(uint64_t word) { return 63u - static_cast<uint32_t>(__builtin_clzll(word)); }

  void Reset() {
    l2 = 0;
    std::memset(l1, 0, sizeof(l1));
    std::memset(l0, 0, sizeof(l0));
  }

  void Insert(uint32_t key) {
    ASSUME(key < kNumPricePoints);
    l0[key >> 6] |= 1ull << (key & 63);
    l1[key >> 12] |= 1ull << ((key >> 6) & 63);
    l2 |= 1ull << (key >> 12);
  }

  void Erase(uint32_t key) {
    ASSUME(key < kNumPricePoints);
    const uint64_t word0 = l0[key >> 6] & ~(1ull << (key & 63));
    l0[key >> 6] = word0;
    if (word0 != 0) return;
    const uint64_t word1 = l1[key >> 12] & ~(1ull << ((key >> 6) & 63));
    l1[key >> 12] = word1;
    if (word1 != 0) return;
    l2 &= ~(1ull << (key >> 12));
  }

  uint32_t Max() const {
    if (l2 == 0) return 0;
    const uint32_t idx2 = HighBit(l2);
    const uint32_t idx1 = idx2 * 64u + HighBit(l1[idx2]);
    return idx1 * 64u + HighBit(l0[idx1]);
  }
};

// Ascending keys, best at the end. Gallop from the end: updates cluster near the best.
template <>
struct KeyIndex<LevelIndex::sorted_vector> : ExactNext<KeyIndex<LevelIndex::sorted_vector>> {
  uint32_t count;
  uint32_t keys[kNumPricePoints];

  void Reset() { count = 0; }

  // first idx with keys[idx] >= key
  uint32_t LowerBound(uint32_t key) const {
    uint32_t hi = count;
    uint32_t lo = 0;
    uint32_t step = 1;
    while (hi >= step) {
      if (keys[hi - step] < key) {
        lo = hi - step + 1;
        break;
      }
      hi -= step;
      step <<= 1;
    }
    while (lo < hi) {
      const uint32_t mid = lo + (hi - lo) / 2;
      if (keys[mid] < key) {
        lo = mid + 1;
      } else {
        hi = mid;
      }
    }
    return lo;
  }

  void Insert(uint32_t key) {
    ASSUME(count < kNumPricePoints);
    const uint32_t pos = LowerBound(key);
    std::memmove(keys + pos + 1, keys + pos, (count - pos) * sizeof(uint32_t));
    keys[pos] = key;
    ++count;
  }

  void Erase(uint32_t key) {
    const uint32_t pos = LowerBound(key);
    ASSUME(pos < count && keys[pos] == key);
    std::memmove(keys + pos, keys + pos + 1, (count - pos - 1) * sizeof(uint32_t));
    --count;
  }

  uint32_t Max() const { return count == 0 ? 0 : keys[count - 1]; }
};

#ifdef OB_TOP_STATS
// instrumented builds only: per process counters, dumped by the adapter at unload
struct TopStats {
  uint64_t insert_count;
  uint64_t erase_count;
  uint64_t find_count;
  uint64_t rebuild_count;
  uint64_t set_min_count;
  uint64_t split_count;
  uint64_t merge_count;
  uint64_t block_count_sum;
  uint64_t block_count_hist[20];  // bucket = bit width of block_count, sampled at each FindTop
  uint32_t block_count_max;
};
inline TopStats g_top_stats;
#define OB_TOP_STAT(field) (++g_top_stats.field)
#else
#define OB_TOP_STAT(field) ((void)0)
#endif

// 2-level B+tree. Top range: block min keys (sorted) + pool slot per block.
// Block: BLOCK_SIZE sorted keys, tail padded with EMPTY so every rank scan has a fixed trip count.
// Invariant: adjacent blocks hold > BLOCK_SIZE / 2 keys together -> block_count < 4 * N / BLOCK_SIZE + 1.
//   top_min   [ 3 | 40 | 900 ]
//   top_slot  [ 7 |  2 |   5 ]  -> blocks[7] = {3..39}, blocks[2] = {40..899}, ...
// `search` mirrors top_min in a c_top structure: rebuilt when block_count changes, point updated on min change.
#ifndef OB_ROOT_BLOCK_SIZE
#define OB_ROOT_BLOCK_SIZE 32
#endif
template <TopSearch c_top>
struct RootRange : ExactNext<RootRange<c_top>> {
  static constexpr uint32_t BLOCK_SIZE = OB_ROOT_BLOCK_SIZE;
  static constexpr uint32_t MAX_BLOCK_COUNT = 4 * kNumPricePoints / BLOCK_SIZE + 2;
  static constexpr uint32_t TOP_CAPACITY = (MAX_BLOCK_COUNT + TOP_LANE_COUNT - 1) / TOP_LANE_COUNT * TOP_LANE_COUNT;
  static constexpr uint32_t EMPTY = TOP_EMPTY;

  struct Block {
    uint32_t keys[BLOCK_SIZE];
    uint32_t count;
  };

  uint32_t block_count;
  uint32_t pool_used_count;
  uint32_t free_count;
  alignas(64) uint32_t top_min[TOP_CAPACITY];
  uint32_t top_slot[TOP_CAPACITY];
  TopTree<c_top, TOP_CAPACITY> search;
  uint32_t free_slot[MAX_BLOCK_COUNT];
  Block blocks[MAX_BLOCK_COUNT];

  void Reset() {
    block_count = 0;
    pool_used_count = 0;
    free_count = 0;
    for (uint32_t idx = 0; idx < TOP_CAPACITY; ++idx) top_min[idx] = EMPTY;
  }

  uint32_t AllocBlock() {
    const uint32_t slot = free_count != 0 ? free_slot[--free_count] : pool_used_count++;
    ASSUME(slot < MAX_BLOCK_COUNT);
    Block& block = blocks[slot];
    for (uint32_t idx = 0; idx < BLOCK_SIZE; ++idx) block.keys[idx] = EMPTY;
    block.count = 0;
    return slot;
  }

  // top idx of the last block with min <= key, block 0 when key < every min
  uint32_t FindTop(uint32_t key) const {
#ifdef OB_TOP_STATS
    OB_TOP_STAT(find_count);
    g_top_stats.block_count_sum += block_count;
    ++g_top_stats.block_count_hist[32 - __builtin_clz(block_count | 1)];
    if (block_count > g_top_stats.block_count_max) g_top_stats.block_count_max = block_count;
#endif
    return search.Find(top_min, key);
  }

  void RebuildTop() {
    OB_TOP_STAT(rebuild_count);
    search.Build(top_min, block_count);
  }

  void SetTopMin(uint32_t top_idx, uint32_t key) {
    OB_TOP_STAT(set_min_count);
    top_min[top_idx] = key;
    search.SetMin(top_idx, key);
  }

  // count of keys < key in the block
  static uint32_t Rank(const Block& block, uint32_t key) {
    uint32_t rank = 0;
    for (uint32_t idx = 0; idx < BLOCK_SIZE; ++idx) rank += block.keys[idx] < key;
    return rank;
  }

  // shift top range right from top_idx, open a hole at top_idx
  void OpenTop(uint32_t top_idx) {
    ASSUME(block_count < MAX_BLOCK_COUNT);
    const uint32_t move_count = block_count - top_idx;
    std::memmove(top_min + top_idx + 1, top_min + top_idx, move_count * sizeof(uint32_t));
    std::memmove(top_slot + top_idx + 1, top_slot + top_idx, move_count * sizeof(uint32_t));
    ++block_count;
  }

  // shift top range left over top_idx, free its pool slot
  void CloseTop(uint32_t top_idx) {
    free_slot[free_count++] = top_slot[top_idx];
    const uint32_t move_count = block_count - top_idx - 1;
    std::memmove(top_min + top_idx, top_min + top_idx + 1, move_count * sizeof(uint32_t));
    std::memmove(top_slot + top_idx, top_slot + top_idx + 1, move_count * sizeof(uint32_t));
    --block_count;
    top_min[block_count] = EMPTY;
    if (block_count != 0) RebuildTop();
  }

  // full block -> two half blocks, new one at top_idx + 1
  void Split(uint32_t top_idx) {
    constexpr uint32_t HALF = BLOCK_SIZE / 2;
    const uint32_t new_slot = AllocBlock();
    Block& low = blocks[top_slot[top_idx]];
    Block& high = blocks[new_slot];
    for (uint32_t idx = 0; idx < HALF; ++idx) {
      high.keys[idx] = low.keys[HALF + idx];
      low.keys[HALF + idx] = EMPTY;
    }
    high.count = HALF;
    low.count = HALF;
    OpenTop(top_idx + 1);
    top_min[top_idx + 1] = high.keys[0];
    top_slot[top_idx + 1] = new_slot;
    RebuildTop();
    OB_TOP_STAT(split_count);
  }

  // append block top_idx + 1 into block top_idx
  void MergeNext(uint32_t top_idx) {
    Block& low = blocks[top_slot[top_idx]];
    const Block& high = blocks[top_slot[top_idx + 1]];
    std::memcpy(low.keys + low.count, high.keys, high.count * sizeof(uint32_t));
    low.count += high.count;
    OB_TOP_STAT(merge_count);
    CloseTop(top_idx + 1);
  }

  void Insert(uint32_t key) {
    ASSUME(key < kNumPricePoints);
    OB_TOP_STAT(insert_count);
    if (block_count == 0) {
      const uint32_t slot = AllocBlock();
      blocks[slot].keys[0] = key;
      blocks[slot].count = 1;
      top_min[0] = key;
      top_slot[0] = slot;
      block_count = 1;
      RebuildTop();
      return;
    }

    uint32_t top_idx = FindTop(key);
    if (blocks[top_slot[top_idx]].count == BLOCK_SIZE) {
      Split(top_idx);
      top_idx += key >= top_min[top_idx + 1];
    }

    // insert key
    Block& block = blocks[top_slot[top_idx]];
    const uint32_t pos = Rank(block, key);
    std::memmove(block.keys + pos + 1, block.keys + pos, (block.count - pos) * sizeof(uint32_t));
    block.keys[pos] = key;
    ++block.count;
    if (pos == 0) SetTopMin(top_idx, key);
  }

  void Erase(uint32_t key) {
    ASSUME(key < kNumPricePoints);
    OB_TOP_STAT(erase_count);
    const uint32_t top_idx = FindTop(key);
    Block& block = blocks[top_slot[top_idx]];
    const uint32_t pos = Rank(block, key);
    ASSUME(pos < block.count && block.keys[pos] == key);

    // remove key
    std::memmove(block.keys + pos, block.keys + pos + 1, (block.count - pos - 1) * sizeof(uint32_t));
    --block.count;
    block.keys[block.count] = EMPTY;
    if (block.count == 0) {
      CloseTop(top_idx);
      return;
    }
    if (pos == 0) SetTopMin(top_idx, block.keys[0]);

    // merge underfull neighbour
    constexpr uint32_t MERGE_LIMIT = BLOCK_SIZE / 2;
    if (top_idx > 0 && block.count + blocks[top_slot[top_idx - 1]].count <= MERGE_LIMIT) {
      MergeNext(top_idx - 1);
    } else if (top_idx + 1 < block_count && block.count + blocks[top_slot[top_idx + 1]].count <= MERGE_LIMIT) {
      MergeNext(top_idx);
    }
  }

  uint32_t Max() const {
    if (block_count == 0) return 0;
    const Block& block = blocks[top_slot[block_count - 1]];
    return block.keys[block.count - 1];
  }
};

template <>
struct KeyIndex<LevelIndex::root_range> : RootRange<TopSearch::linear> {};
template <>
struct KeyIndex<LevelIndex::root_eytzinger> : RootRange<TopSearch::eytzinger> {};
template <>
struct KeyIndex<LevelIndex::root_eytzinger_prefetch> : RootRange<TopSearch::eytzinger_prefetch> {};
template <>
struct KeyIndex<LevelIndex::root_tern_global> : RootRange<TopSearch::tern_global> {};
template <>
struct KeyIndex<LevelIndex::root_tern_subtree> : RootRange<TopSearch::tern_subtree> {};
template <>
struct KeyIndex<LevelIndex::root_tern_global_branchy> : RootRange<TopSearch::tern_global_branchy> {};
template <>
struct KeyIndex<LevelIndex::root_stree16> : RootRange<TopSearch::stree16> {};

template <>
struct KeyIndex<LevelIndex::rbtree> : ExactNext<KeyIndex<LevelIndex::rbtree>> {
  std::set<uint32_t> keys;

  void Reset() { keys.clear(); }
  void Insert(uint32_t key) { keys.insert(key); }
  void Erase(uint32_t key) { keys.erase(key); }
  uint32_t Max() const { return keys.empty() ? 0 : *keys.rbegin(); }
};

}  // namespace OB
