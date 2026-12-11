#include "stream.h"

#include <array>
#include <numeric>
#include <utility>

std::optional<std::vector<uint8_t>> loadFile(const char* path) {
  FILE* file = std::fopen(path, "rb");
  if (file == nullptr) return std::nullopt;
  std::fseek(file, 0, SEEK_END);
  const long size = std::ftell(file);
  std::fseek(file, 0, SEEK_SET);
  std::vector<uint8_t> buf(static_cast<size_t>(size));
  const size_t got = std::fread(buf.data(), 1, buf.size(), file);
  std::fclose(file);
  if (got != buf.size()) return std::nullopt;
  return buf;
}

namespace {

struct DirectoryScan {
  std::vector<std::string> names;  // by locate
  size_t ref_count;                // A/F/U messages: upper bound of refs
};

DirectoryScan scanDirectory(const uint8_t* data, size_t size) {
  DirectoryScan scan{std::vector<std::string>(LOCATE_COUNT), 0};
  const uint8_t* const end = data + size;
  const uint8_t* cursor = data;
  while (cursor + 2 <= end) {
    const uint16_t length = itch_real::get_u16(cursor);
    if (cursor + 2 + length > end) break;
    const uint8_t* body = cursor + 2;
    const char type = static_cast<char>(body[0]);
    if (type == 'R') {
      const itch_real::StockDirectory msg = itch_real::decode_directory(body);
      std::string name(msg.stock, sizeof(msg.stock));
      name.erase(name.find_last_not_of(' ') + 1);
      scan.names[msg.h.stock_locate] = name;
    } else if (type == 'A' || type == 'F' || type == 'U') {
      ++scan.ref_count;
    }
    cursor += 2 + length;
  }
  return scan;
}

StreamSet selectSymbols(std::vector<std::vector<Event>>& by_locate,
                        const Translator& translator,
                        const DirectoryScan& scan, uint32_t symbol_count) {
  StreamSet set;
  set.locate_to_book.assign(LOCATE_COUNT, NO_BOOK);

  std::vector<std::pair<size_t, uint32_t>> candidates;  // (event count, locate)
  for (uint32_t locate = 0; locate < LOCATE_COUNT; ++locate) {
    if (by_locate[locate].empty()) continue;
    const Exclusion exclusion = translator.Classify(locate);
    if (exclusion != Exclusion::none) {
      ++set.excluded_counts[static_cast<size_t>(exclusion)];
      continue;
    }
    candidates.emplace_back(by_locate[locate].size(), locate);
  }
  std::sort(candidates.begin(), candidates.end(),
            [](const auto& lhs, const auto& rhs) {
              return lhs.first != rhs.first ? lhs.first > rhs.first
                                            : lhs.second < rhs.second;
            });
  if (candidates.size() > symbol_count) candidates.resize(symbol_count);

  for (const auto& [event_count, locate] : candidates) {
    set.locate_to_book[locate] = static_cast<uint32_t>(set.streams.size());
    set.names.push_back(scan.names[locate]);
    set.order_counts.push_back(translator.Tally(locate).order_count);
    set.ref_count_hint += translator.Tally(locate).order_count +
                          translator.Tally(locate).skipped_add_count +
                          translator.Tally(locate).skipped_dependent_count;
    set.skipped_add_count += translator.Tally(locate).skipped_add_count;
    set.skipped_dependent_count += translator.Tally(locate).skipped_dependent_count;
    for (const Event& event : by_locate[locate])
      ++set.kind_counts[static_cast<size_t>(event.kind)];
    set.event_count += event_count;
    set.streams.push_back(std::move(by_locate[locate]));
  }
  return set;
}

}  // namespace

StreamSet buildStreams(const uint8_t* data, size_t size,
                       uint32_t symbol_count) {
  const DirectoryScan scan = scanDirectory(data, size);

  std::vector<uint32_t> identity(LOCATE_COUNT);
  std::iota(identity.begin(), identity.end(), 0u);
  Translator translator(identity.data(), LOCATE_COUNT, scan.ref_count);
  std::vector<std::vector<Event>> by_locate(LOCATE_COUNT);
  const uint64_t message_count =
      walkFile(data, size, translator, [&](uint32_t locate, const Event& event) {
        by_locate[locate].push_back(event);
      });

  StreamSet set = selectSymbols(by_locate, translator, scan, symbol_count);
  set.message_count = message_count;
  return set;
}

void printSummary(FILE* out, const char* path, const StreamSet& set,
                  uint64_t gate_hash) {
  std::fprintf(out, "file %s\n", path);
  std::fprintf(out, "messages %llu\n",
               static_cast<unsigned long long>(set.message_count));
  std::fprintf(out, "symbols %zu events %llu add %llu cancel %llu taker %llu\n",
               set.names.size(),
               static_cast<unsigned long long>(set.event_count),
               static_cast<unsigned long long>(
                   set.kind_counts[static_cast<size_t>(EventKind::add)]),
               static_cast<unsigned long long>(
                   set.kind_counts[static_cast<size_t>(EventKind::cancel)]),
               static_cast<unsigned long long>(
                   set.kind_counts[static_cast<size_t>(EventKind::taker)]));
  const uint64_t skipped_count = set.skipped_add_count + set.skipped_dependent_count;
  std::fprintf(out, "skipped adds %llu dependent %llu pct_of_events %.2f\n",
               static_cast<unsigned long long>(set.skipped_add_count),
               static_cast<unsigned long long>(set.skipped_dependent_count),
               100.0 * static_cast<double>(skipped_count) /
                   static_cast<double>(set.event_count));
  std::fprintf(out, "taker_pct_of_events %.3f\n",
               100.0 * static_cast<double>(set.kind_counts[static_cast<size_t>(EventKind::taker)]) /
                   static_cast<double>(set.event_count));
  std::fprintf(out, "excluded");
  for (size_t idx = 1; idx < EXCLUSION_COUNT; ++idx)
    std::fprintf(out, " %s %u", EXCLUSION_NAME[idx], set.excluded_counts[idx]);
  std::fprintf(out, "\nnames");
  for (const std::string& name : set.names) std::fprintf(out, " %s", name.c_str());
  std::fprintf(out, "\ngate_hash 0x%016llx\n",
               static_cast<unsigned long long>(gate_hash));
}
