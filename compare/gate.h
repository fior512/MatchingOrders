#pragma once

#include <cstdint>
#include <cstdio>
#include <vector>

#include "book_kind.h"
#include "stream.h"

// 1 adapter per selected symbol, per book kind
struct Fleet {
  std::vector<Adapter<Book::quantcup>> quantcup;
  std::vector<Adapter<Book::liquibook>> liquibook;
};

inline Fleet makeFleet(const StreamSet& set) {
  Fleet fleet;
  const size_t symbol_count = set.order_counts.size();
  fleet.quantcup.reserve(symbol_count);
  fleet.liquibook.reserve(symbol_count);
  for (size_t idx = 0; idx < symbol_count; ++idx) {
    fleet.quantcup.emplace_back(static_cast<uint32_t>(idx), set.order_counts[idx]);
    fleet.liquibook.emplace_back(static_cast<uint32_t>(idx), set.order_counts[idx]);
  }
  return fleet;
}

template <Book c_book>
inline std::vector<Adapter<c_book>>& adaptersOf(Fleet& fleet) {
  if constexpr (c_book == Book::quantcup) {
    return fleet.quantcup;
  } else {
    return fleet.liquibook;
  }
}

template <Book c_book>
inline uint64_t foldFills(const std::vector<Adapter<c_book>>& adapters) {
  constexpr uint64_t MULTIPLIER = 0x9E3779B97F4A7C15ULL;
  uint64_t hash = 0;
  for (const Adapter<c_book>& adapter : adapters) {
    const FillSink& sink = adapter.Fills();
    hash = (hash ^ sink.hash) * MULTIPLIER;
    hash = (hash ^ sink.fill_count) * MULTIPLIER;
    hash = (hash ^ sink.share_count) * MULTIPLIER;
  }
  return hash;
}

template <Book c_book>
inline uint64_t totalFills(const std::vector<Adapter<c_book>>& adapters) {
  uint64_t fill_count = 0;
  for (const Adapter<c_book>& adapter : adapters) fill_count += adapter.Fills().fill_count;
  return fill_count;
}

template <Book c_book>
inline uint64_t totalShares(const std::vector<Adapter<c_book>>& adapters) {
  uint64_t share_count = 0;
  for (const Adapter<c_book>& adapter : adapters) share_count += adapter.Fills().share_count;
  return share_count;
}

// per-symbol hash, fill count, share count must match
inline bool checkGate(const Fleet& fleet, const StreamSet& set, FILE* err) {
  for (size_t idx = 0; idx < fleet.quantcup.size(); ++idx) {
    const FillSink& lhs = fleet.quantcup[idx].Fills();
    const FillSink& rhs = fleet.liquibook[idx].Fills();
    if (lhs.hash == rhs.hash && lhs.fill_count == rhs.fill_count &&
        lhs.share_count == rhs.share_count)
      continue;
    std::fprintf(err,
                 "GATE FAIL symbol %s (book %zu): quantcup hash 0x%016llx fills "
                 "%llu shares %llu, liquibook hash 0x%016llx fills %llu shares "
                 "%llu\n",
                 set.names[idx].c_str(), idx,
                 static_cast<unsigned long long>(lhs.hash),
                 static_cast<unsigned long long>(lhs.fill_count),
                 static_cast<unsigned long long>(lhs.share_count),
                 static_cast<unsigned long long>(rhs.hash),
                 static_cast<unsigned long long>(rhs.fill_count),
                 static_cast<unsigned long long>(rhs.share_count));
    return false;
  }
  return true;
}
