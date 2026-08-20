#pragma once

// Write-ahead log for gateway.cpp's standing exchange process. Logs
// inbound commands (Add/Cancel), not executions: matching here is fully
// deterministic (fixed arena, monotonic curOrderID_, FIFO per level, no
// clock/RNG in the matching path), so replaying the same command sequence
// into a fresh ShardedExchange rebuilds the identical book. Logging
// executions instead would be redundant and wouldn't let you recover -
// they're a function of the commands, not new information.
//
// Group commit: entries stage in memory, WAL::commit() writes the whole
// staged batch with 1 write() + 1 fdatasync(). A per-order fsync caps
// throughput at the device's sync rate (hundreds-to-low-thousands/s on
// consumer NVMe) - four orders of magnitude off this repo's wired
// throughput. Batching the sync is the one decision that determines
// whether this lands at 10^3 or 10^6 orders/s; see PERFORMANCE.md's WAL
// section for the measured delta.
//
// File layout: [8-byte header: durable entry count][preallocated data
// region]. The file is fallocate()'d to its full size up front so data
// writes never change st_size - that's what lets fdatasync skip the
// inode-metadata flush. But that same preallocation means raw file size
// can't be used to tell "how much is real data" from "how much is
// reserved-but-never-written space": an early version of this file used
// lseek(SEEK_END) for that and replayed 101001 zero-filled garbage
// entries from the unwritten tail of a preallocated file on the very
// first crash-recovery test. The header exists specifically to answer
// "how much is real" without trusting file size - updated (and synced)
// only after the data it covers is itself durable, so a crash between the
// 2 writes conservatively loses the latest batch rather than exposing a
// half-written one on replay.
//
// Known limitation, not attempted here: no snapshot/compaction. The log
// grows monotonically across restarts and replay has no bound past
// kMaxNumOrders per symbol (same arena cap the gateway already enforces
// for live traffic) - a real deployment needs periodic snapshots to keep
// both the log size and replay time bounded. Flagged, not silently
// papered over.

#include <fcntl.h>
#include <unistd.h>

#include <cstdint>
#include <cstdio>
#include <cstring>
#include <vector>

#include "types.h"

namespace wal {

enum class EntryType : uint8_t { kAdd = 0, kCancel = 1 };

// POD, raw-writable: symbolId instead of shard.h's Command::bookId so
// replay can go through ShardedExchange's public submit()/cancel() (which
// take symbolId) without needing a bookId->symbolId reverse map.
struct Entry {
  EntryType type;
  uint32_t symbolId;
  union {
    t_order order;      // valid when type == kAdd
    t_orderid orderid;  // valid when type == kCancel
  };
};

class Wal {
 public:
  static constexpr size_t kHeaderBytes = sizeof(uint64_t);

  // preallocateBytes: fixed size for the data region (header is extra),
  // fallocate'd once at open. No dynamic growth - a run that fills the
  // log stops accepting new orders rather than silently falling back to
  // fsync-per-write (see commit()).
  bool open(const char* path, size_t preallocateBytes) {
    fd_ = ::open(path, O_RDWR | O_CREAT, 0644);
    if (fd_ < 0) return false;
    const off_t size = lseek(fd_, 0, SEEK_END);
    if (size < 0) return false;

    uint64_t durableCount = 0;
    if (static_cast<size_t>(size) >= kHeaderBytes) {
      if (pread(fd_, &durableCount, kHeaderBytes, 0) != static_cast<ssize_t>(kHeaderBytes)) {
        return false;
      }
    } else {
      // Fresh file: write a zero header before fallocate extends st_size,
      // so a torn/short header can never be mistaken for stale data.
      if (pwrite(fd_, &durableCount, kHeaderBytes, 0) != static_cast<ssize_t>(kHeaderBytes)) {
        return false;
      }
    }

    const off_t wantSize = static_cast<off_t>(kHeaderBytes + preallocateBytes);
    if (size < wantSize) {
      if (fallocate(fd_, 0, 0, wantSize) != 0) return false;
    }

    capacityBytes_ = preallocateBytes;
    durableEntries_ = durableCount;
    writeOffset_ = durableCount * sizeof(Entry);
    return true;
  }

  // Replays every entry the header says is durable (from a prior run)
  // into `visit`, called once per entry in log order. Returns false and
  // stops early if `visit` does (e.g. the gateway's arena-cap check
  // refusing a symbol past kMaxNumOrders - see the header comment's known
  // limitation).
  template <typename Visit>
  bool replay(Visit&& visit) {
    if (durableEntries_ == 0) return true;
    std::vector<Entry> buf(durableEntries_);
    const size_t bytes = durableEntries_ * sizeof(Entry);
    size_t got = 0;
    while (got < bytes) {
      const ssize_t n = pread(fd_, reinterpret_cast<uint8_t*>(buf.data()) + got, bytes - got,
                               static_cast<off_t>(kHeaderBytes + got));
      if (n <= 0) break;
      got += static_cast<size_t>(n);
    }
    const size_t count = got / sizeof(Entry);
    for (size_t i = 0; i < count; ++i) {
      if (!visit(buf[i])) return false;
    }
    return true;
  }

  bool hasExisting() const { return durableEntries_ > 0; }

  // Group commit: writes the whole staged batch, 1 write() + 1
  // fdatasync() for the data, then 1 more write()+fdatasync() to publish
  // the new durable count in the header - 2 syncs per batch, not 2 per
  // order, so still O(1) regardless of batch size. The header update is
  // last on purpose: if a crash lands between the data sync and the
  // header sync, replay sees the OLD count and just doesn't replay this
  // batch, rather than replaying a batch whose sync may not have landed.
  // sync=false (QC_WAL_SYNC=0) skips both fdatasyncs - still writes, used
  // to measure durability's own throughput cost, see PERFORMANCE.md.
  bool commit(const std::vector<Entry>& batch, bool sync) {
    if (batch.empty()) return true;
    const size_t bytes = batch.size() * sizeof(Entry);
    if (writeOffset_ + bytes > capacityBytes_) return false;  // log full, no dynamic growth

    size_t written = 0;
    const uint8_t* src = reinterpret_cast<const uint8_t*>(batch.data());
    while (written < bytes) {
      const ssize_t n = pwrite(fd_, src + written, bytes - written,
                                static_cast<off_t>(kHeaderBytes + writeOffset_ + written));
      if (n <= 0) return false;
      written += static_cast<size_t>(n);
    }
    if (sync && fdatasync(fd_) != 0) return false;

    durableEntries_ += batch.size();
    if (pwrite(fd_, &durableEntries_, kHeaderBytes, 0) != static_cast<ssize_t>(kHeaderBytes)) {
      return false;
    }
    if (sync && fdatasync(fd_) != 0) return false;

    writeOffset_ += bytes;
    return true;
  }

  ~Wal() { if (fd_ >= 0) close(fd_); }

 private:
  int fd_ = -1;
  uint64_t durableEntries_ = 0;
  size_t writeOffset_ = 0;
  size_t capacityBytes_ = 0;
};

}  // namespace wal
