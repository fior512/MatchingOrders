// bench_pipeline's ~13-14 M orders/s wired number has zero durability in it.
// Sweeps batch size x sync on/off on the same group-commit path gateway.cpp uses;
// sync=off isolates write() cost so the delta is the durability cost specifically.

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <vector>

#include "score_feed.h"
#include "wal.h"

namespace {

constexpr int kBatchSizes[] = {1, 8, 32, 128, 256};
constexpr int kWarmupBatches = 100;
constexpr int kMeasureMs = 500;

double runOne(int batchSize, bool sync) {
  const char* path = "/tmp/bench_wal_scratch.dat";
  remove(path);
  wal::Wal w;
  if (!w.open(path, 512ull * 1024 * 1024)) {
    fprintf(stderr, "failed to open %s\n", path);
    exit(1);
  }

  const int n = sizeof(raw_feed) / sizeof(t_order);
  std::vector<wal::Entry> batch(static_cast<size_t>(batchSize));
  int feedPos = 0;

  auto fillBatch = [&]() {
    for (int i = 0; i < batchSize; ++i) {
      wal::Entry& e = batch[static_cast<size_t>(i)];
      e.type = wal::EntryType::kAdd;
      e.symbolId = 0;
      e.order = raw_feed[feedPos];
      feedPos = (feedPos + 1) % n;
    }
  };

  for (int i = 0; i < kWarmupBatches; ++i) {
    fillBatch();
    if (!w.commit(batch, sync)) {
      fprintf(stderr, "log full during warmup\n");
      exit(1);
    }
  }

  long long committed = 0;
  const auto t0 = std::chrono::steady_clock::now();
  auto elapsed = [&] { return std::chrono::steady_clock::now() - t0; };
  while (
      std::chrono::duration_cast<std::chrono::milliseconds>(elapsed()).count() <
      kMeasureMs) {
    fillBatch();
    if (!w.commit(batch, sync)) break;  // log full: stop, report what fit
    committed += batchSize;
  }
  const double elapsedNs =
      std::chrono::duration<double, std::nano>(elapsed()).count();

  remove(path);
  return committed > 0 ? elapsedNs / static_cast<double>(committed) : -1.0;
}

}  // namespace


int main() {
  printf("WAL commit cost, isolated (no network, no matching)\n");
  printf("group commit: 1 write()+fdatasync() per batch, not per order\n\n");
  printf("%-12s %14s %14s %14s\n",
         "batch",
         "sync ns/order",
         "sync M/s",
         "sync/nosync x");
  for (int bs : kBatchSizes) {
    const double syncNs = runOne(bs, true);
    const double nosyncNs = runOne(bs, false);
    printf("%-12d %14.1f %14.2f %14.1f\n",
           bs,
           syncNs,
           1000.0 / syncNs,
           nosyncNs > 0 ? syncNs / nosyncNs : -1.0);
  }
  printf("\n%-12s %14s %14s\n", "batch", "nosync ns/order", "nosync M/s");
  for (int bs : kBatchSizes) {
    const double nosyncNs = runOne(bs, false);
    printf("%-12d %14.1f %14.2f\n", bs, nosyncNs, 1000.0 / nosyncNs);
  }
  return 0;
}
