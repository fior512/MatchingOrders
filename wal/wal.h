#pragma once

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
      if (pread(fd_, &durableCount, kHeaderBytes, 0) !=
          static_cast<ssize_t>(kHeaderBytes)) {
        return false;
      }
    } else {
      // Fresh file: write a zero header before fallocate extends st_size,
      // so a torn/short header can never be mistaken for stale data.
      if (pwrite(fd_, &durableCount, kHeaderBytes, 0) !=
          static_cast<ssize_t>(kHeaderBytes)) {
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
      const ssize_t n = pread(fd_,
                              reinterpret_cast<uint8_t*>(buf.data()) + got,
                              bytes - got,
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
    if (writeOffset_ + bytes > capacityBytes_)
      return false;  // log full, no dynamic growth

    size_t written = 0;
    const uint8_t* src = reinterpret_cast<const uint8_t*>(batch.data());
    while (written < bytes) {
      const ssize_t n =
          pwrite(fd_,
                 src + written,
                 bytes - written,
                 static_cast<off_t>(kHeaderBytes + writeOffset_ + written));
      if (n <= 0) return false;
      written += static_cast<size_t>(n);
    }
    if (sync && fdatasync(fd_) != 0) return false;

    durableEntries_ += batch.size();
    if (pwrite(fd_, &durableEntries_, kHeaderBytes, 0) !=
        static_cast<ssize_t>(kHeaderBytes)) {
      return false;
    }
    if (sync && fdatasync(fd_) != 0) return false;

    writeOffset_ += bytes;
    return true;
  }

  ~Wal() {
    if (fd_ >= 0) close(fd_);
  }

 private:
  int fd_ = -1;
  uint64_t durableEntries_ = 0;
  size_t writeOffset_ = 0;
  size_t capacityBytes_ = 0;
};

}  // namespace wal
