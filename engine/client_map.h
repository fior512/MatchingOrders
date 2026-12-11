#pragma once

#include <cstdint>
#include <cstring>
#include <memory>

#include "assume.h"

namespace OB {

// Resting client id -> internal slot. Open addressing, linear probing,
// backward-shift erase (no tombstones), power of 2 capacity, load <= 1/2.
class ClientMap {
 public:
  // slot 0 = empty, internal slots start at 1 so every u64 key is valid
  struct Entry {
    uint64_t key;
    uint32_t slot;
    uint32_t price_side;  // caller payload, price | side bit
  };

  void Init(uint32_t capacity_log2) {
    ASSUME(capacity_log2 >= 1 && capacity_log2 < 32);
    if (capacity_log2 != capacity_log2_) {
      entries_ = std::make_unique<Entry[]>(size_t(1) << capacity_log2);
      capacity_log2_ = capacity_log2;
    } else {
      std::memset(entries_.get(), 0, (size_t(1) << capacity_log2) * sizeof(Entry));
    }
    mask_ = (size_t(1) << capacity_log2) - 1;
    shift_ = 64 - capacity_log2;
    live_count_ = 0;
  }

  bool HasRoom() const { return live_count_ <= mask_ / 2; }

  Entry* Find(uint64_t key) {
    for (size_t idx = Home(key);; idx = (idx + 1) & mask_) {
      Entry& entry = entries_[idx];
      if (entry.slot == 0) return nullptr;
      if (entry.key == key) return &entry;
    }
  }

  // same key present: payload overwritten
  void Insert(uint64_t key, uint32_t slot, uint32_t price_side) {
    ASSUME(slot != 0);
    size_t idx = Home(key);
    while (entries_[idx].slot != 0 && entries_[idx].key != key) idx = (idx + 1) & mask_;
    live_count_ += entries_[idx].slot == 0;
    entries_[idx] = Entry{key, slot, price_side};
  }

  void Erase(uint64_t key) {
    Entry* entry = Find(key);
    if (entry != nullptr) EraseAt(entry);
  }

  void EraseAt(Entry* entry) {
    size_t hole = size_t(entry - entries_.get());
    for (size_t idx = (hole + 1) & mask_; entries_[idx].slot != 0; idx = (idx + 1) & mask_) {
      // entry at idx may move into hole iff its home is not in (hole, idx] cyclically
      const size_t home = Home(entries_[idx].key);
      const bool stays = hole <= idx ? (hole < home && home <= idx) : (hole < home || home <= idx);
      if (stays) continue;
      entries_[hole] = entries_[idx];
      hole = idx;
    }
    entries_[hole].slot = 0;
    --live_count_;
  }

 private:
  // fibonacci hash: top bits of key * 2^64 / phi
  size_t Home(uint64_t key) const { return size_t((key * 0x9E3779B97F4A7C15ull) >> shift_); }

  std::unique_ptr<Entry[]> entries_;
  size_t mask_ = 0;
  uint32_t shift_ = 0;
  uint32_t capacity_log2_ = 0;
  uint32_t live_count_ = 0;
};

}  // namespace OB
