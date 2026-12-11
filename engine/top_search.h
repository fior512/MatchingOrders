#pragma once

#include <array>
#include <cstddef>
#include <cstdint>

#include "assume.h"

#ifdef __AVX512F__
#include <immintrin.h>
#endif

namespace OB {

// Top-level search over a sorted array of unique uint32 keys (block min keys).
// Every structure: Build(sorted, count), Find(sorted, key), SetMin(rank, key).
//   Find   -> idx of the last key <= key, 0 when key < every key. Needs count >= 1.
//   SetMin -> sorted[rank] was overwritten by an order preserving key.
// `sorted` is 64B aligned and padded with TOP_EMPTY up to a multiple of TOP_LANE_COUNT.
// TOP_EMPTY > every real key, so `<= key` is false on padding.
enum class TopSearch : uint8_t {
  linear,
  eytzinger,
  eytzinger_prefetch,
  tern_global,
  tern_subtree,
  tern_global_branchy,
  stree16,
  count
};

struct TopSearchRecipe {
  const char* name;
};

inline constexpr std::array<TopSearchRecipe, size_t(TopSearch::count)> TOP_SEARCH_RECIPE = {{
    {"linear"},
    {"eytzinger"},
    {"eytzinger_prefetch"},
    {"tern_global"},
    {"tern_subtree"},
    {"tern_global_branchy"},
    {"stree16"},
}};

// ternary node child pick: 2 compares + add, or 2 branches
enum class Select : uint8_t { branchless, branchy };

// where the binary levels live relative to the ternary ones
//   global : ternary stages, then binary levels, each its own BFS array
//   subtree: ternary stages, then one blocked [binary subtree | 16-key leaves] per ternary child
enum class Junction : uint8_t { global, subtree };

inline constexpr uint32_t TOP_LANE_COUNT = 16;
inline constexpr uint32_t TOP_EMPTY = UINT32_MAX;

constexpr uint32_t CeilLog2(uint32_t value) {
  uint32_t log = 0;
  while ((1ull << log) < value) ++log;
  return log;
}

constexpr uint32_t RoundUp16(uint32_t value) { return (value + 15u) / 16u * 16u; }

// count of keys <= key in 16 sorted lanes (64B aligned)
inline uint32_t LeCount16(const uint32_t* lanes, uint32_t key) {
#ifdef __AVX512F__
  const __mmask16 le_mask = _mm512_cmple_epu32_mask(_mm512_load_si512(lanes), _mm512_set1_epi32(static_cast<int>(key)));
  return static_cast<uint32_t>(__builtin_popcount(le_mask));
#else
  uint32_t le_count = 0;
  for (uint32_t lane = 0; lane < TOP_LANE_COUNT; ++lane) le_count += lanes[lane] <= key;
  return le_count;
#endif
}

// count of keys <= key -> idx of the last such key, 0 when none
inline uint32_t PredIdx(uint32_t le_count) { return le_count - (le_count != 0); }

// reference: scan every lane, no structure
template <uint32_t c_capacity>
struct LinearTop {
  uint32_t count;

  void Build(const uint32_t*, uint32_t new_count) { count = new_count; }
  void SetMin(uint32_t, uint32_t) {}

  uint32_t Find(const uint32_t* sorted, uint32_t key) const {
    const uint32_t padded_count = RoundUp16(count);
    uint32_t le_count = 0;
    for (uint32_t idx = 0; idx < padded_count; ++idx) le_count += sorted[idx] <= key;
    return PredIdx(le_count);
  }
};

// Implicit BST in BFS order, perfect tree of 2^height - 1 slots padded with TOP_EMPTY.
//   slot 1 = root, children 2s / 2s + 1, in-order rank of slot (depth d, offset o):
//   rank = ((2 * o + 1) << (height - 1 - d)) - 1
//   descent: slot = 2 * slot + (keys[slot] <= key); after `height` steps the last left turn
//   is the first key > key: slot >>= ffs(~slot) strips trailing right turns and that turn.
//   rank_of_slot[0] = count: no left turn means every key <= key.
// Prefetch: keys + 16 * slot = first of the 16 slots 4 levels below, one cache line.
template <uint32_t c_capacity, bool c_prefetch>
struct EytzingerTop {
  static constexpr uint32_t HEIGHT_MAX = CeilLog2(c_capacity + 1);
  static constexpr uint32_t SLOT_COUNT = 1u << HEIGHT_MAX;

  uint32_t height;
  alignas(64) uint32_t keys[SLOT_COUNT + 16];
  uint32_t rank_of_slot[SLOT_COUNT];
  uint32_t slot_of_rank[c_capacity];

  void Build(const uint32_t* sorted, uint32_t count) {
    ASSUME(count >= 1 && count <= c_capacity);
    height = CeilLog2(count + 1);
    rank_of_slot[0] = count;
    for (uint32_t depth = 0; depth < height; ++depth) {
      const uint32_t shift = height - 1 - depth;
      const uint32_t first_slot = 1u << depth;
      for (uint32_t offset = 0; offset < first_slot; ++offset) {
        const uint32_t slot = first_slot + offset;
        const uint32_t rank = ((2 * offset + 1) << shift) - 1;
        const bool real = rank < count;
        keys[slot] = real ? sorted[rank] : TOP_EMPTY;
        rank_of_slot[slot] = rank;
        if (real) slot_of_rank[rank] = slot;
      }
    }
  }

  void SetMin(uint32_t rank, uint32_t key) { keys[slot_of_rank[rank]] = key; }

  uint32_t Find(const uint32_t*, uint32_t key) const {
    uint32_t slot = 1;
    for (uint32_t depth = 0; depth < height; ++depth) {
      if constexpr (c_prefetch) __builtin_prefetch(keys + 16 * slot);
      slot = 2 * slot + (keys[slot] <= key);
    }
    slot >>= __builtin_ffs(static_cast<int>(~slot));
    return PredIdx(rank_of_slot[slot]);
  }
};

// Routing tree over leaf_count = ceil(count / 16) leaves of 16 keys, boundary q = sorted[16 * q].
// P = 3^tern_levels * 2^bin_levels >= leaf_count leaves, padded boundaries = TOP_EMPTY.
//   ternary node over leaves [lo, lo + 3w): pivots m(lo + w), m(lo + 2w), child = (key >= p0) + (key >= p1)
//   binary node over [lo, lo + 2w): pivot m(lo + w), child = key >= pivot
//   leaf: LeCount16 over the 16 keys, one AVX-512 vector.
//
// global layout (store[], u32 slots):
//   [ T0 | T1 .......... | B0 ........ | B1 ................ | B2 ... ]
//     1x2  3x2 pivots      3^a x1       3^a*2 x1               3^a*4 x1
//   stage s at 3^s - 1, binary level t at (3^a - 1) + 3^a * (2^t - 1); leaves = sorted itself
//
// subtree layout (store[], 64B aligned blocks):
//   [ T0 | T1 .. | pad16 | block 0 | block 1 | ... | block 3^a - 1 ]
//   block = [ pad | bin pivots k=1..2^b-1 BFS | pad to PIV | leaf 0 (16) | leaf 1 (16) | ... | leaf 2^b - 1 ]
//   PIV = max(16, 2^b), stride = PIV + 16 * 2^b; leaf keys are copied from sorted
template <uint32_t c_capacity, Junction c_junction, Select c_select>
struct TernBinTop {
  static constexpr uint32_t TERN_LEVELS_MAX = 4;
  static constexpr uint32_t LEAF_COUNT_MAX = c_capacity / TOP_LANE_COUNT;
  static constexpr uint32_t STORE_CAPACITY = 48 * LEAF_COUNT_MAX + 128;
  static_assert(c_capacity % TOP_LANE_COUNT == 0, "capacity in whole leaves");

  uint32_t tern_levels;
  uint32_t bin_levels;
  uint32_t block_base;
  uint32_t block_stride;
  uint32_t pivot_count;
  alignas(64) uint32_t store[STORE_CAPACITY];
  uint32_t slot_of_boundary[2 * LEAF_COUNT_MAX + 1];

  struct Split {
    uint32_t tern_levels;
    uint32_t bin_levels;
  };

  // most ternary levels (<= TERN_LEVELS_MAX) with 3^a <= leaf_count, binary levels cover the rest
  static Split ChooseSplit(uint32_t leaf_count) {
    uint32_t tern_levels = 0;
    uint32_t width = 1;
    while (tern_levels < TERN_LEVELS_MAX && width * 3 <= leaf_count) {
      width *= 3;
      ++tern_levels;
    }
    return {tern_levels, CeilLog2((leaf_count + width - 1) / width)};
  }

  // boundary q key, TOP_EMPTY past the real leaves
  static uint32_t Boundary(const uint32_t* sorted, uint32_t leaf_count, uint32_t q) {
    return q < leaf_count ? sorted[q * TOP_LANE_COUNT] : TOP_EMPTY;
  }

  void Put(uint32_t slot, uint32_t boundary, uint32_t key) {
    store[slot] = key;
    slot_of_boundary[boundary] = slot;
  }

  void Build(const uint32_t* sorted, uint32_t count) {
    ASSUME(count >= 1 && count <= c_capacity);
    const uint32_t leaf_count = (count + TOP_LANE_COUNT - 1) / TOP_LANE_COUNT;
    const Split split = ChooseSplit(leaf_count);
    tern_levels = split.tern_levels;
    bin_levels = split.bin_levels;
    uint32_t tern_width = 1;
    for (uint32_t stage = 0; stage < tern_levels; ++stage) tern_width *= 3;
    const uint32_t leaf_total = tern_width << bin_levels;

    // ternary stages
    uint32_t stage_width = 1;
    for (uint32_t stage = 0; stage < tern_levels; ++stage) {
      const uint32_t third = leaf_total / (3 * stage_width);
      for (uint32_t node = 0; node < stage_width; ++node) {
        const uint32_t slot = stage_width - 1 + 2 * node;
        const uint32_t low = node * 3 * third;
        Put(slot, low + third, Boundary(sorted, leaf_count, low + third));
        Put(slot + 1, low + 2 * third, Boundary(sorted, leaf_count, low + 2 * third));
      }
      stage_width *= 3;
    }

    if constexpr (c_junction == Junction::global) {
      // binary levels
      uint32_t base = tern_width - 1;
      uint32_t level_width = tern_width;
      for (uint32_t level = 0; level < bin_levels; ++level) {
        const uint32_t span = 1u << (bin_levels - level);
        for (uint32_t node = 0; node < level_width; ++node) {
          const uint32_t boundary = node * span + span / 2;
          Put(base + node, boundary, Boundary(sorted, leaf_count, boundary));
        }
        base += level_width;
        level_width *= 2;
      }
    } else {
      // blocks
      const uint32_t leaves_per_block = 1u << bin_levels;
      pivot_count = leaves_per_block > TOP_LANE_COUNT ? leaves_per_block : TOP_LANE_COUNT;
      block_stride = pivot_count + TOP_LANE_COUNT * leaves_per_block;
      block_base = RoundUp16(tern_width - 1);
      ASSUME(block_base + tern_width * block_stride <= STORE_CAPACITY);
      for (uint32_t child = 0; child < tern_width; ++child) {
        if (child * leaves_per_block >= leaf_count) break;
        uint32_t* block = store + block_base + child * block_stride;
        block[0] = TOP_EMPTY;
        for (uint32_t node = 1; node < leaves_per_block; ++node) {
          const uint32_t depth = 31u - static_cast<uint32_t>(__builtin_clz(node));
          const uint32_t span = 1u << (bin_levels - depth);
          const uint32_t boundary = child * leaves_per_block + (node - (1u << depth)) * span + span / 2;
          Put(block_base + child * block_stride + node, boundary, Boundary(sorted, leaf_count, boundary));
        }
        for (uint32_t local = 0; local < leaves_per_block; ++local) {
          const uint32_t leaf = child * leaves_per_block + local;
          if (leaf >= leaf_count) break;
          uint32_t* lanes = block + pivot_count + TOP_LANE_COUNT * local;
          for (uint32_t lane = 0; lane < TOP_LANE_COUNT; ++lane) {
            const uint32_t rank = leaf * TOP_LANE_COUNT + lane;
            lanes[lane] = rank < count ? sorted[rank] : TOP_EMPTY;
          }
        }
      }
    }
  }

  void SetMin(uint32_t rank, uint32_t key) {
    const uint32_t leaf = rank / TOP_LANE_COUNT;
    if (rank % TOP_LANE_COUNT == 0 && leaf != 0) store[slot_of_boundary[leaf]] = key;
    if constexpr (c_junction == Junction::subtree) {
      const uint32_t child = leaf >> bin_levels;
      const uint32_t local = leaf & ((1u << bin_levels) - 1);
      store[block_base + child * block_stride + pivot_count + TOP_LANE_COUNT * local + rank % TOP_LANE_COUNT] = key;
    }
  }

  // child of ternary stage node
  uint32_t TernChild(uint32_t stage_width, uint32_t node, uint32_t key) const {
    const uint32_t* pivots = store + (stage_width - 1) + 2 * node;
    if constexpr (c_select == Select::branchless) {
      return static_cast<uint32_t>(key >= pivots[0]) + static_cast<uint32_t>(key >= pivots[1]);
    } else {
      if (key < pivots[0]) return 0;
      if (key < pivots[1]) return 1;
      return 2;
    }
  }

  uint32_t Find(const uint32_t* sorted, uint32_t key) const {
    uint32_t node = 0;
    uint32_t stage_width = 1;
    for (uint32_t stage = 0; stage < tern_levels; ++stage) {
      node = 3 * node + TernChild(stage_width, node, key);
      stage_width *= 3;
    }

    if constexpr (c_junction == Junction::global) {
      uint32_t base = stage_width - 1;
      uint32_t level_width = stage_width;
      for (uint32_t level = 0; level < bin_levels; ++level) {
        if constexpr (c_select == Select::branchless) {
          node = 2 * node + (key >= store[base + node]);
        } else {
          if (key >= store[base + node]) {
            node = 2 * node + 1;
            asm volatile("");  // keeps the branch, no cmov
          } else {
            node = 2 * node;
          }
        }
        base += level_width;
        level_width *= 2;
      }
      return PredIdx(TOP_LANE_COUNT * node + LeCount16(sorted + TOP_LANE_COUNT * node, key));
    } else {
      const uint32_t* block = store + block_base + node * block_stride;
      uint32_t slot = 1;
      for (uint32_t level = 0; level < bin_levels; ++level) slot = 2 * slot + (key >= block[slot]);
      const uint32_t local = slot - (1u << bin_levels);
      const uint32_t leaf = (node << bin_levels) + local;
      return PredIdx(TOP_LANE_COUNT * leaf + LeCount16(block + pivot_count + TOP_LANE_COUNT * local, key));
    }
  }
};

// 17-ary static B-tree: node = 16 pivots = one vector, child = LeCount16 of the node.
//   level h: 17^h nodes at store[17^h - 1 + 16 * node]; leaves = sorted itself
//   node n of level h, pivot i = m(17^(H-h-1) * (17 * n + i + 1))
//   [ root(16) | 17 nodes x 16 | 289 nodes x 16 | ... ]
template <uint32_t c_capacity>
struct Stree16Top {
  static constexpr uint32_t ARITY = TOP_LANE_COUNT + 1;
  static constexpr uint32_t LEAF_COUNT_MAX = c_capacity / TOP_LANE_COUNT;
  static constexpr uint32_t LEVEL_MAX = [] {
    uint32_t level_count = 0;
    uint64_t width = 1;
    while (width < LEAF_COUNT_MAX) {
      width *= ARITY;
      ++level_count;
    }
    return level_count;
  }();
  static constexpr uint32_t STORE_CAPACITY = [] {
    uint32_t width = 1;
    for (uint32_t level = 0; level < LEVEL_MAX; ++level) width *= ARITY;
    return width > 1 ? width - 1 : 16u;
  }();
  static_assert(c_capacity % TOP_LANE_COUNT == 0, "capacity in whole leaves");

  uint32_t level_count;
  alignas(64) uint32_t store[STORE_CAPACITY];

  void Build(const uint32_t* sorted, uint32_t count) {
    ASSUME(count >= 1 && count <= c_capacity);
    const uint32_t leaf_count = (count + TOP_LANE_COUNT - 1) / TOP_LANE_COUNT;
    level_count = 0;
    uint32_t leaf_total = 1;
    while (leaf_total < leaf_count) {
      leaf_total *= ARITY;
      ++level_count;
    }
    uint32_t level_width = 1;
    uint32_t child_span = leaf_total;
    for (uint32_t level = 0; level < level_count; ++level) {
      child_span /= ARITY;
      for (uint32_t node = 0; node < level_width; ++node) {
        uint32_t* pivots = store + (level_width - 1) + TOP_LANE_COUNT * node;
        for (uint32_t pivot = 0; pivot < TOP_LANE_COUNT; ++pivot) {
          const uint32_t boundary = child_span * (ARITY * node + pivot + 1);
          pivots[pivot] = boundary < leaf_count ? sorted[boundary * TOP_LANE_COUNT] : TOP_EMPTY;
        }
      }
      level_width *= ARITY;
    }
  }

  void SetMin(uint32_t rank, uint32_t key) {
    const uint32_t boundary = rank / TOP_LANE_COUNT;
    if (rank % TOP_LANE_COUNT != 0 || boundary == 0) return;
    // boundary = 17^v * m, m % 17 != 0 -> level_count - 1 - v, node m / 17, pivot m % 17 - 1
    uint32_t multiple = boundary;
    uint32_t lower_levels = 0;
    while (multiple % ARITY == 0) {
      multiple /= ARITY;
      ++lower_levels;
    }
    const uint32_t level = level_count - 1 - lower_levels;
    uint32_t level_width = 1;
    for (uint32_t step = 0; step < level; ++step) level_width *= ARITY;
    store[(level_width - 1) + TOP_LANE_COUNT * (multiple / ARITY) + (multiple % ARITY - 1)] = key;
  }

  uint32_t Find(const uint32_t* sorted, uint32_t key) const {
    uint32_t node = 0;
    uint32_t base = 0;
    uint32_t level_width = 1;
    for (uint32_t level = 0; level < level_count; ++level) {
      node = node * ARITY + LeCount16(store + base + TOP_LANE_COUNT * node, key);
      base += TOP_LANE_COUNT * level_width;
      level_width *= ARITY;
    }
    return PredIdx(TOP_LANE_COUNT * node + LeCount16(sorted + TOP_LANE_COUNT * node, key));
  }
};

template <TopSearch c_top, uint32_t c_capacity>
struct TopTreeOf;

template <uint32_t c_capacity>
struct TopTreeOf<TopSearch::linear, c_capacity> {
  using type = LinearTop<c_capacity>;
};
template <uint32_t c_capacity>
struct TopTreeOf<TopSearch::eytzinger, c_capacity> {
  using type = EytzingerTop<c_capacity, false>;
};
template <uint32_t c_capacity>
struct TopTreeOf<TopSearch::eytzinger_prefetch, c_capacity> {
  using type = EytzingerTop<c_capacity, true>;
};
template <uint32_t c_capacity>
struct TopTreeOf<TopSearch::tern_global, c_capacity> {
  using type = TernBinTop<c_capacity, Junction::global, Select::branchless>;
};
template <uint32_t c_capacity>
struct TopTreeOf<TopSearch::tern_subtree, c_capacity> {
  using type = TernBinTop<c_capacity, Junction::subtree, Select::branchless>;
};
template <uint32_t c_capacity>
struct TopTreeOf<TopSearch::tern_global_branchy, c_capacity> {
  using type = TernBinTop<c_capacity, Junction::global, Select::branchy>;
};
template <uint32_t c_capacity>
struct TopTreeOf<TopSearch::stree16, c_capacity> {
  using type = Stree16Top<c_capacity>;
};

template <TopSearch c_top, uint32_t c_capacity>
using TopTree = typename TopTreeOf<c_top, c_capacity>::type;

}  // namespace OB
