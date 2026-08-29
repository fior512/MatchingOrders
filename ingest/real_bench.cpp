// Real-ITCH ground-truth check for item 9 (PERFORMANCE.md TODO): does the
// engine's narrow t_price/Field types actually survive contact with a real
// NASDAQ ITCH 5.0 file, and how does decode throughput compare to a
// verified claim (CppTrader: 24 ns/msg, 41M msg/s, real 283M-message file)?
//
// Input: testdata/itch_sample.bin, a decompressed slice of NASDAQ's own
// 08300819.NASDAQ_ITCH50.gz (emi.nasdaq.com/ITCH, HTTPS mirror). Not
// checked into git - multi-hundred-MB binary, regenerate with:
//   curl -r 0-52428800 -o testdata/itch_sample.gz \
//     "https://emi.nasdaq.com/ITCH/Nasdaq%20ITCH/08302019.NASDAQ_ITCH50.gz"
//   zcat testdata/itch_sample.gz > testdata/itch_sample.bin
//
// 2 passes: decode-only throughput (all 14 message types seen in the
// sample), then a narrowing pass over Add Order messages (A/F) only -
// real ITCH's 8-byte stock / 4-decimal price onto this engine's 4-char
// Field / 2-decimal-digit uint16 t_price - counting exactly how much of
// that narrowing is lossy instead of leaving it as a qualitative note.

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <vector>

#include "itch_real.h"
#include "types.h"

namespace {

std::vector<uint8_t> read_file(const char* path) {
  FILE* f = fopen(path, "rb");
  if (f == nullptr) {
    fprintf(
        stderr, "can't open %s - see header comment to regenerate it\n", path);
    exit(1);
  }
  fseek(f, 0, SEEK_END);
  const long size = ftell(f);
  fseek(f, 0, SEEK_SET);
  std::vector<uint8_t> buf(static_cast<size_t>(size));
  const size_t got = fread(buf.data(), 1, buf.size(), f);
  fclose(f);
  if (got != buf.size()) {
    fprintf(stderr, "short read on %s\n", path);
    exit(1);
  }
  return buf;
}

// Narrows a real 8-byte space-padded stock symbol onto this engine's
// 4-char Field. Real ITCH symbols are left-justified, space-padded to 8;
// trailing spaces trimmed before measuring real length.
int real_symbol_len(const char stock[8]) {
  int len = 8;
  while (len > 0 && stock[len - 1] == ' ') --len;
  return len;
}

}  // namespace


int main(int argc, char** argv) {
  const char* path = argc > 1 ? argv[1] : "testdata/itch_sample.bin";
  const std::vector<uint8_t> data = read_file(path);
  const uint8_t* const base = data.data();
  const size_t n = data.size();

  printf("real ITCH file: %s, %zu bytes\n\n", path, n);

  // === Pass 1: decode-only throughput, every message type in the file ===
  long long counts[256] = {0};
  long long total_frames = 0;
  size_t pos = 0;
  size_t desync_at = static_cast<size_t>(-1);

  // Sink prevents the compiler from proving this loop's result is unused
  // and deleting it - same DCE risk as bench_ingest.cpp.
  volatile uint64_t sink = 0;

  const auto t0 = std::chrono::steady_clock::now();
  while (pos + 2 <= n) {
    const uint16_t len = itch_real::get_u16(base + pos);
    if (pos + 2 + len > n)
      break;  // final frame truncated by the range-request cutoff
    const uint8_t* body = base + pos + 2;
    const char type = static_cast<char>(body[0]);
    const int expect = itch_real::expected_len(type);
    if (expect < 0 || expect != static_cast<int>(len)) {
      desync_at = pos;
      break;
    }
    switch (type) {
      case 'A':
      case 'F': {
        const itch_real::AddOrder m = itch_real::decode_add(body);
        sink += m.order_ref ^ m.price_x10000;
        break;
      }
      case 'E': {
        const itch_real::OrderExecuted m = itch_real::decode_executed(body);
        sink += m.order_ref ^ m.match_number;
        break;
      }
      case 'C': {
        const itch_real::OrderExecutedWithPrice m =
            itch_real::decode_executed_price(body);
        sink += m.order_ref ^ m.price_x10000;
        break;
      }
      case 'X': {
        const itch_real::OrderCancel m = itch_real::decode_cancel(body);
        sink += m.order_ref ^ m.cancelled_shares;
        break;
      }
      case 'D': {
        const itch_real::OrderDelete m = itch_real::decode_delete(body);
        sink += m.order_ref;
        break;
      }
      case 'U': {
        const itch_real::OrderReplace m = itch_real::decode_replace(body);
        sink += m.original_order_ref ^ m.new_order_ref;
        break;
      }
      case 'P': {
        const itch_real::Trade m = itch_real::decode_trade(body);
        sink += m.order_ref ^ m.match_number;
        break;
      }
      case 'R': {
        const itch_real::StockDirectory m = itch_real::decode_directory(body);
        sink += static_cast<unsigned char>(m.stock[0]);
        break;
      }
      default: {
        const itch_real::Header h = itch_real::decode_header(body);
        sink += h.timestamp_ns;
        break;
      }
    }
    counts[static_cast<unsigned char>(type)]++;
    ++total_frames;
    pos += 2 + len;
  }
  const auto t1 = std::chrono::steady_clock::now();
  asm volatile("" : : "g"(sink) : "memory");

  const double elapsed_ns =
      std::chrono::duration<double, std::nano>(t1 - t0).count();
  printf(
      "=== decode-only throughput, %lld messages, 14 real ITCH 5.0 types ===\n",
      total_frames);
  printf("%.2f ns/msg, %.2f M msg/s\n",
         elapsed_ns / total_frames,
         total_frames / (elapsed_ns / 1e3));
  printf(
      "(CppTrader's own claim, real 283M-msg file, for comparison: 24 ns/msg, "
      "41 M msg/s)\n\n");

  if (desync_at != static_cast<size_t>(-1)) {
    printf(
        "stopped at byte %zu: unrecognized type or length mismatch (expected "
        "past the "
        "range-request cutoff)\n\n",
        desync_at);
  }

  printf("=== message type breakdown ===\n");
  printf("%-6s %10s\n", "type", "count");
  for (int t = 0; t < 256; ++t) {
    if (counts[t] > 0) printf("%-6c %10lld\n", static_cast<char>(t), counts[t]);
  }

  // === Pass 2: narrowing check, Add Order (A/F) only ===
  // Real: 8-byte stock, u32 price with 4 implied decimals (max ~429496.7295).
  // Engine: 4-char Field, uint16 t_price with 2 implied decimals (max 655.35).
  long long add_total = 0;
  long long symbol_truncates =
      0;  // real symbol >4 chars, engine's Field can't hold it
  long long price_overflows =
      0;  // real price, at 2 decimals, exceeds t_price's uint16 range
  long long price_loses_precision =
      0;  // real price has non-zero 3rd/4th decimal digit

  pos = 0;
  while (pos + 2 <= n) {
    const uint16_t len = itch_real::get_u16(base + pos);
    if (pos + 2 + len > n) break;
    const uint8_t* body = base + pos + 2;
    const char type = static_cast<char>(body[0]);
    const int expect = itch_real::expected_len(type);
    if (expect < 0 || expect != static_cast<int>(len)) break;
    if (type == 'A' || type == 'F') {
      const itch_real::AddOrder m = itch_real::decode_add(body);
      ++add_total;
      if (real_symbol_len(m.stock) > static_cast<int>(OB::kFieldLength))
        ++symbol_truncates;
      const uint32_t price_x100 =
          m.price_x10000 / 100;  // 4 decimals -> 2 decimals
      if (price_x100 > OB::kMaxPrice) ++price_overflows;
      if (m.price_x10000 % 100 != 0) ++price_loses_precision;
    }
    pos += 2 + len;
  }

  printf(
      "\n=== narrowing check: real ITCH Add Order -> this engine's t_order "
      "===\n");
  printf("Add Order messages (A+F): %lld\n", add_total);
  printf("%-28s %12lld  %6.2f%%\n",
         "symbol >4 chars (truncates)",
         symbol_truncates,
         100.0 * static_cast<double>(symbol_truncates) /
             static_cast<double>(add_total));
  printf("%-28s %12lld  %6.2f%%\n",
         "price > 655.35 (overflows)",
         price_overflows,
         100.0 * static_cast<double>(price_overflows) /
             static_cast<double>(add_total));
  printf("%-28s %12lld  %6.2f%%\n",
         "price sub-cent (loses digits)",
         price_loses_precision,
         100.0 * static_cast<double>(price_loses_precision) /
             static_cast<double>(add_total));

  return 0;
}
