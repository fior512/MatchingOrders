// Does MPI beat shard.h's shared-memory design for this workload?
// shard.h already shards by symbol across cores with a lock-free SPSC
// ring (see PERFORMANCE.md's sharding sections) - that only works inside
// 1 machine. MPI's real fit, per the existing "Multi-VM sharding" TODO
// item, is spreading shards across separate machines once a single box's
// core count runs out. This measures the same-box case first: is MPI's
// message-passing overhead worth it even before crossing a network, or
// does it only pay off once you're actually distributed.
//
// 1 producer rank (rank 0) + N worker ranks, each worker owns 1 symbol
// (same "1 shard = 1 symbol" simplification bench_sharded.cpp uses).
// Producer sends the replayed feed as batched Command structs (matches
// shard.h's own kBatchSize=256 batching - per-message MPI_Send would hit
// the same per-message tax score.cpp's original harness paid).
//
// Run: mpirun -np <workers+1> ./bench_mpi <replays>

#include <mpi.h>

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <vector>

#include "order_book.h"
#include "score_feed.h"
#include "types.h"

namespace {
constexpr uint32_t kBatchSize = 256;
constexpr long long kExecsPerReplay = 33774;  // same feed as bench_sharded.cpp

// enum Type : uint8_t { Add, Cancel, Reset }, bookId, union{order, orderid}.
// Matches shard.h's Command layout exactly (POD, safe to MPI_BYTE across
// ranks - homogeneous x86_64 job, no serialization needed).
struct Command {
  uint8_t type;
  uint32_t bookId;
  union {
    t_order order;
    t_orderid orderid;
  };
};
constexpr uint8_t kAdd = 0;
constexpr uint8_t kCancel = 1;

long long gExecCount = 0;
}  // namespace


void execution(t_execution) { ++gExecCount; }


namespace {

void producerRank(int numWorkers, int replays) {
  const int n = static_cast<int>(sizeof(raw_feed) / sizeof(t_order));
  std::vector<Command> batch;
  batch.reserve(kBatchSize);

  const auto t0 = std::chrono::steady_clock::now();
  for (int worker = 1; worker <= numWorkers; ++worker) {
    for (int r = 0; r < replays; ++r) {
      batch.clear();
      for (int i = 0; i < n; ++i) {
        Command cmd;
        cmd.bookId = 0;
        // price == 0 is this feed's cancel sentinel (size carries the
        // order id to cancel), same convention feedOnce() uses in
        // sharding/bench.cpp - not really an Add with price 0.
        if (raw_feed[i].price == 0) {
          cmd.type = kCancel;
          cmd.orderid = raw_feed[i].size;
        } else {
          cmd.type = kAdd;
          cmd.order = raw_feed[i];
        }
        batch.push_back(cmd);
        if (batch.size() == kBatchSize) {
          MPI_Send(batch.data(),
                   static_cast<int>(batch.size() * sizeof(Command)),
                   MPI_BYTE,
                   worker,
                   0,
                   MPI_COMM_WORLD);
          batch.clear();
        }
      }
      if (!batch.empty()) {
        MPI_Send(batch.data(),
                 static_cast<int>(batch.size() * sizeof(Command)),
                 MPI_BYTE,
                 worker,
                 0,
                 MPI_COMM_WORLD);
        batch.clear();
      }
      // Reset between replays, same as bench_sharded.cpp's resetSymbol():
      // without it, replay r+1 starts from replay r's already-filled book
      // instead of a fresh one, and execution counts stop matching
      // kExecsPerReplay per replay.
      if (r + 1 < replays)
        MPI_Send(nullptr, 0, MPI_BYTE, worker, 3, MPI_COMM_WORLD);
    }
    // 0-length message: end of stream for this worker.
    MPI_Send(nullptr, 0, MPI_BYTE, worker, 1, MPI_COMM_WORLD);
  }

  // Wait for every worker's completion ack before timing stops - the
  // producer finishing its sends doesn't mean the workers finished
  // matching, MPI_Send only guarantees the local buffer is free to reuse.
  long long totalExecs = 0;
  for (int worker = 1; worker <= numWorkers; ++worker) {
    long long execs = 0;
    MPI_Recv(
        &execs, 1, MPI_LONG_LONG, worker, 2, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
    totalExecs += execs;
  }
  const auto t1 = std::chrono::steady_clock::now();

  const double secs = std::chrono::duration<double>(t1 - t0).count();
  const long long totalOrders =
      static_cast<long long>(n) * numWorkers * replays;
  const long long expectedExecs = kExecsPerReplay * numWorkers * replays;
  printf(
      "MPI sharded: %d workers, %d replays, %lld orders, %.4fs, %.2f M "
      "orders/s\n",
      numWorkers,
      replays,
      totalOrders,
      secs,
      static_cast<double>(totalOrders) / secs / 1e6);
  if (totalExecs != expectedExecs) {
    printf(
        "MISMATCH: executions=%lld expected=%lld\n", totalExecs, expectedExecs);
  }
}

void workerRank(int rank) {
  (void)rank;
  // Heap, not stack: OrderBook is ~33MB (kMaxNumOrders=2,000,000 arena,
  // see engine/constants.h), well past the default 8MB stack. A stack
  // local here segfaults on the first touch past the guard page.
  auto book = std::make_unique<OB::OrderBook>();
  book->initialize();
  std::vector<Command> buf(kBatchSize);

  for (;;) {
    MPI_Status status;
    MPI_Probe(0, MPI_ANY_TAG, MPI_COMM_WORLD, &status);
    if (status.MPI_TAG == 1) {
      // End of stream: drain the 0-length message itself.
      MPI_Recv(nullptr, 0, MPI_BYTE, 0, 1, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
      break;
    }
    if (status.MPI_TAG == 3) {
      // Reset between replays, matches the producer's comment above.
      MPI_Recv(nullptr, 0, MPI_BYTE, 0, 3, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
      book->initialize();
      continue;
    }
    int bytes = 0;
    MPI_Get_count(&status, MPI_BYTE, &bytes);
    const int count = bytes / static_cast<int>(sizeof(Command));
    MPI_Recv(
        buf.data(), bytes, MPI_BYTE, 0, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
    for (int i = 0; i < count; ++i) {
      const Command& cmd = buf[static_cast<size_t>(i)];
      if (cmd.type == kAdd) {
        book->limit(cmd.order);
      } else {
        book->cancel(cmd.orderid);
      }
    }
  }

  MPI_Send(&gExecCount, 1, MPI_LONG_LONG, 0, 2, MPI_COMM_WORLD);
}

}  // namespace


int main(int argc, char** argv) {
  MPI_Init(&argc, &argv);
  int rank = 0, size = 0;
  MPI_Comm_rank(MPI_COMM_WORLD, &rank);
  MPI_Comm_size(MPI_COMM_WORLD, &size);

  const int replays = argc > 1 ? atoi(argv[1]) : 500;
  const int numWorkers = size - 1;
  if (numWorkers < 1) {
    if (rank == 0)
      fprintf(stderr, "need at least 2 ranks (1 producer + 1+ workers)\n");
    MPI_Finalize();
    return 1;
  }

  if (rank == 0) {
    producerRank(numWorkers, replays);
  } else {
    workerRank(rank);
  }

  MPI_Finalize();
  return 0;
}
