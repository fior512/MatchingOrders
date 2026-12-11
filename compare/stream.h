#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <optional>
#include <string>
#include <vector>

#include "assume.h"
#include "constants.h"
#include "event.h"
#include "itch_real.h"

constexpr size_t LOCATE_COUNT = 65536;
constexpr uint32_t NO_BOOK = UINT32_MAX;

// engine sentinels: price 0 is "no price", kMaxPrice never matches as an ask
constexpr uint32_t MIN_PRICE_CENTS = OB::kMinPrice;
constexpr uint32_t MAX_PRICE_CENTS = OB::kMaxPrice - 1;
// ids are bump-allocated per initialize(), never reused
constexpr uint32_t MAX_ORDER_COUNT = OB::kMaxNumOrders - 1;

enum class Exclusion : uint8_t { none, orders, live, count };
constexpr size_t EXCLUSION_COUNT = static_cast<size_t>(Exclusion::count);
constexpr const char* EXCLUSION_NAME[EXCLUSION_COUNT] = {"none", "orders",
                                                         "live"};

// empty == 0: memset clears. skipped: out-of-range add, every dependent event dropped
enum class RefState : uint8_t { empty, live, dead, skipped };

struct RefSlot {
  uint64_t ref;
  uint32_t order_idx;
  uint32_t remaining;
  uint32_t price;
  Side side;
  RefState state;
};

// insert-only open addressing, capacity >= 2x hint, so probes always end
class RefMap {
 public:
  explicit RefMap(size_t ref_count_hint) {
    size_t capacity = 16;
    while (capacity < 2 * ref_count_hint) capacity <<= 1;
    slots.resize(capacity);
    mask = capacity - 1;
    shift = 64 - __builtin_ctzll(capacity);
  }

  void Clear() { std::memset(slots.data(), 0, slots.size() * sizeof(RefSlot)); }

  RefSlot& Insert(uint64_t ref) {
    size_t idx = Home(ref);
    while (slots[idx].state != RefState::empty && slots[idx].ref != ref)
      idx = (idx + 1) & mask;
    return slots[idx];
  }

  RefSlot* Find(uint64_t ref) {
    size_t idx = Home(ref);
    for (;;) {
      RefSlot& slot = slots[idx];
      if (slot.state == RefState::empty) return nullptr;
      if (slot.ref == ref) return &slot;
      idx = (idx + 1) & mask;
    }
  }

 private:
  size_t Home(uint64_t ref) const {
    constexpr uint64_t MULTIPLIER = 0x9E3779B97F4A7C15ULL;
    return static_cast<size_t>((ref * MULTIPLIER) >> shift);
  }

  std::vector<RefSlot> slots;
  size_t mask = 0;
  unsigned shift = 0;
};

struct BookTally {
  uint32_t order_count;  // adds + takers: engine id budget
  uint32_t live_count;
  uint32_t max_live_count;
  uint32_t skipped_add_count;        // price outside engine range, or 0 shares
  uint32_t skipped_dependent_count;  // D/X/U/E/C on a skipped ref, or C price out of range
};

// ITCH message -> book events. One owner of the A/F/D/X/U/E/C rules, used
// by the cold stream stage and by the e2e timed loop.
class Translator {
 public:
  Translator(const uint32_t* locate_table, size_t book_count,
             size_t ref_count_hint)
      : locate_to_book(locate_table),
        tallies(book_count),
        refs(ref_count_hint) {}

  void Reset() {
    std::fill(tallies.begin(), tallies.end(), BookTally{});
    refs.Clear();
  }

  const BookTally& Tally(uint32_t book) const { return tallies[book]; }

  Exclusion Classify(uint32_t book) const {
    const BookTally& tally = tallies[book];
    if (tally.order_count > MAX_ORDER_COUNT) return Exclusion::orders;
    if (tally.max_live_count > OB::kMaxLiveOrders) return Exclusion::live;
    return Exclusion::none;
  }

  // emit(book, Event)
  template <class Emit>
  inline void OnMessage(const uint8_t* body, Emit&& emit) {
    switch (static_cast<char>(body[0])) {
      case 'A':
      case 'F': {
        const uint32_t book = BookOf(body);
        if (book == NO_BOOK) return;
        const itch_real::AddOrder msg = itch_real::decode_add(body);
        AddOrder(book, msg.order_ref, msg.side == 'S' ? Side::sell : Side::buy,
                 msg.price_x10000, msg.shares, emit);
        return;
      }
      case 'D': {
        const uint32_t book = BookOf(body);
        if (book == NO_BOOK) return;
        const itch_real::OrderDelete msg = itch_real::decode_delete(body);
        RefSlot* slot = refs.Find(msg.order_ref);
        if (slot != nullptr) Kill(book, *slot, emit);
        return;
      }
      case 'X': {
        const uint32_t book = BookOf(body);
        if (book == NO_BOOK) return;
        const itch_real::OrderCancel msg = itch_real::decode_cancel(body);
        RefSlot* slot = refs.Find(msg.order_ref);
        if (slot != nullptr) Kill(book, *slot, emit);
        return;
      }
      case 'U': {
        const uint32_t book = BookOf(body);
        if (book == NO_BOOK) return;
        const itch_real::OrderReplace msg = itch_real::decode_replace(body);
        RefSlot* old_slot = refs.Find(msg.original_order_ref);
        if (old_slot == nullptr) return;
        const Side side = old_slot->side;
        if (old_slot->state == RefState::skipped) {
          ++tallies[book].skipped_dependent_count;
          MarkSkipped(msg.new_order_ref, side);
          return;
        }
        Kill(book, *old_slot, emit);
        AddOrder(book, msg.new_order_ref, side, msg.price_x10000, msg.shares,
                 emit);
        return;
      }
      case 'E': {
        const uint32_t book = BookOf(body);
        if (book == NO_BOOK) return;
        const itch_real::OrderExecuted msg = itch_real::decode_executed(body);
        RefSlot* slot = refs.Find(msg.order_ref);
        if (slot == nullptr) return;
        if (slot->state == RefState::skipped) {
          ++tallies[book].skipped_dependent_count;
          return;
        }
        if (slot->state != RefState::live) return;
        TakeLiquidity(book, *slot, msg.executed_shares, slot->price, emit);
        return;
      }
      case 'C': {
        const uint32_t book = BookOf(body);
        if (book == NO_BOOK) return;
        const itch_real::OrderExecutedWithPrice msg =
            itch_real::decode_executed_price(body);
        RefSlot* slot = refs.Find(msg.order_ref);
        if (slot == nullptr) return;
        if (slot->state == RefState::skipped) {
          ++tallies[book].skipped_dependent_count;
          return;
        }
        if (slot->state != RefState::live) return;
        const uint32_t price = msg.price_x10000 / 100;
        if (price < MIN_PRICE_CENTS || price > MAX_PRICE_CENTS) {
          ++tallies[book].skipped_dependent_count;
          return;
        }
        TakeLiquidity(book, *slot, msg.executed_shares,
                      price, emit);
        return;
      }
      default:
        return;
    }
  }

 private:
  uint32_t BookOf(const uint8_t* body) const {
    return locate_to_book[itch_real::get_u16(body + 1)];
  }

  template <class Emit>
  inline void AddOrder(uint32_t book, uint64_t ref, Side side,
                       uint32_t price_x10000, uint32_t shares, Emit& emit) {
    const uint32_t price = price_x10000 / 100;
    BookTally& tally = tallies[book];
    if (shares == 0 || price < MIN_PRICE_CENTS || price > MAX_PRICE_CENTS) {
      ++tally.skipped_add_count;
      MarkSkipped(ref, side);
      return;
    }
    const uint32_t order_idx = tally.order_count++;
    tally.max_live_count = std::max(tally.max_live_count, ++tally.live_count);
    refs.Insert(ref) = RefSlot{ref,
                               order_idx,
                               shares,
                               price,
                               side,
                               RefState::live};
    emit(book, Event{order_idx, shares, price,
                     EventKind::add, side});
  }

  void MarkSkipped(uint64_t ref, Side side) {
    refs.Insert(ref) = RefSlot{ref, 0, 0, 0, side, RefState::skipped};
  }

  template <class Emit>
  inline void Kill(uint32_t book, RefSlot& slot, Emit& emit) {
    if (slot.state == RefState::skipped) ++tallies[book].skipped_dependent_count;
    if (slot.state != RefState::live) return;
    slot.state = RefState::dead;
    --tallies[book].live_count;
    emit(book, Event{slot.order_idx, 0, 0, EventKind::cancel, Side::buy});
  }

  // resting ref executed -> opposite side order crosses it
  template <class Emit>
  inline void TakeLiquidity(uint32_t book, RefSlot& slot, uint32_t shares,
                            uint32_t price, Emit& emit) {
    const uint32_t qty = std::min(shares, slot.remaining);
    if (qty == 0) return;
    slot.remaining -= qty;
    BookTally& tally = tallies[book];
    if (slot.remaining == 0) {
      slot.state = RefState::dead;
      --tally.live_count;
    }
    const Side taker_side = slot.side == Side::buy ? Side::sell : Side::buy;
    emit(book, Event{tally.order_count++, qty, price, EventKind::taker,
                     taker_side});
  }

  const uint32_t* locate_to_book;
  std::vector<BookTally> tallies;
  RefMap refs;
};

// returns message count
template <class Emit>
inline uint64_t walkFile(const uint8_t* data, size_t size,
                         Translator& translator, Emit&& emit) {
  uint64_t message_count = 0;
  const uint8_t* const end = data + size;
  const uint8_t* cursor = data;
  while (cursor + 2 <= end) {
    const uint16_t length = itch_real::get_u16(cursor);
    if (cursor + 2 + length > end) break;
    translator.OnMessage(cursor + 2, emit);
    cursor += 2 + length;
    ++message_count;
  }
  return message_count;
}

struct StreamSet {
  std::vector<std::vector<Event>> streams;  // per selected symbol
  std::vector<std::string> names;
  std::vector<uint32_t> order_counts;
  std::vector<uint32_t> locate_to_book;  // LOCATE_COUNT entries, NO_BOOK if unselected
  uint64_t kind_counts[EVENT_KIND_COUNT] = {};
  uint32_t excluded_counts[EXCLUSION_COUNT] = {};
  uint64_t skipped_add_count = 0;
  uint64_t skipped_dependent_count = 0;
  uint64_t message_count = 0;
  uint64_t event_count = 0;
  size_t ref_count_hint = 0;
};

std::optional<std::vector<uint8_t>> loadFile(const char* path);

StreamSet buildStreams(const uint8_t* data, size_t size, uint32_t symbol_count);

void printSummary(FILE* out, const char* path, const StreamSet& set,
                  uint64_t gate_hash);
