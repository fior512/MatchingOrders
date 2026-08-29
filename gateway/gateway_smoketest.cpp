// Liveness/correctness harness for gateway.cpp (item 10, PERFORMANCE.md
// TODO). Not a throughput benchmark - bench_pipeline.cpp already owns that
// number and a real execution() callback invalidates it anyway (see
// gateway.cpp's header comment). This proves the standing process actually
// works: connect, submit, cross, get filled, get rejected, cancel, get
// rejected for cancelling someone else's order, disconnect.
//
// Usage: start `gateway <port>` first, then `gateway_smoketest <port>`.
// Exits 0 and prints PASS on success, exits 1 and prints the first
// mismatch otherwise.

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <vector>

#include "gateway_wire.h"

namespace {

int gFailures = 0;

void check(bool cond, const char* what) {
  if (cond) {
    printf("  ok: %s\n", what);
  } else {
    printf("  FAIL: %s\n", what);
    ++gFailures;
  }
}

int connectLoopback(int port) {
  const int fd = socket(AF_INET, SOCK_STREAM, 0);
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = htons(static_cast<uint16_t>(port));
  if (connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
    perror("connect");
    exit(1);
  }
  const int one = 1;
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
  timeval tv{2, 0};  // 2s: generous, this is a correctness check not a race
  setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
  return fd;
}

void sendAll(int fd, const uint8_t* buf, size_t len) {
  size_t sent = 0;
  while (sent < len) {
    const ssize_t n = send(fd, buf + sent, len - sent, 0);
    if (n <= 0) {
      perror("send");
      exit(1);
    }
    sent += static_cast<size_t>(n);
  }
}

// Blocking, 1 frame at a time: reads the 2-byte length prefix then that
// many more bytes. Returns {} (empty) on timeout/EOF, which check() below
// turns into a visible FAIL rather than a hang.
std::vector<uint8_t> recvFrame(int fd) {
  uint8_t lenBuf[2];
  size_t got = 0;
  while (got < 2) {
    const ssize_t n = recv(fd, lenBuf + got, 2 - got, 0);
    if (n <= 0) return {};
    got += static_cast<size_t>(n);
  }
  const uint16_t len = gw::get_u16(lenBuf);
  std::vector<uint8_t> body(len);
  got = 0;
  while (got < len) {
    const ssize_t n = recv(fd, body.data() + got, len - got, 0);
    if (n <= 0) return {};
    got += static_cast<size_t>(n);
  }
  return body;
}

void newOrder(int fd,
              const char symbol[4],
              uint8_t side,
              uint16_t price,
              uint32_t size,
              uint32_t clientOrderId) {
  uint8_t out[gw::kNewOrderLen +
              2];  // +2: length prefix, not counted in kNewOrderLen
  gw::NewOrderMsg m;
  std::memcpy(m.symbol, symbol, 4);
  m.side = side;
  m.price = price;
  m.size = size;
  m.clientOrderId = clientOrderId;
  gw::encode_new_order(out, m);
  sendAll(fd, out, sizeof(out));
}

void cancelOrder(int fd, uint64_t exchangeOrderId) {
  uint8_t out[gw::kCancelOrderLen +
              2];  // +2: length prefix, not counted in kCancelOrderLen
  gw::encode_cancel_order(out, exchangeOrderId);
  sendAll(fd, out, sizeof(out));
}

}  // namespace


int main(int argc, char** argv) {
  const int port = argc > 1 ? atoi(argv[1]) : 9000;

  const int a = connectLoopback(port);
  const int b = connectLoopback(port);

  printf("--- resting order, no cross ---\n");
  newOrder(a, "AAPL", /*sell*/ 1, 100, 10, /*clientOrderId*/ 1);
  std::vector<uint8_t> f = recvFrame(a);
  check(!f.empty() && f[0] == gw::kAck, "session A gets Ack for resting sell");
  uint64_t sellOrderId = 0;
  if (!f.empty() && f[0] == gw::kAck) sellOrderId = gw::get_u64(f.data() + 5);

  printf("--- crossing order, expect fills both sides ---\n");
  newOrder(b, "AAPL", /*buy*/ 0, 100, 10, /*clientOrderId*/ 1);
  f = recvFrame(b);
  check(!f.empty() && f[0] == gw::kAck, "session B gets Ack for crossing buy");

  f = recvFrame(a);
  bool aFilled = !f.empty() && f[0] == gw::kExecution;
  if (aFilled) {
    const gw::ExecutionMsg m = gw::decode_execution(f.data());
    aFilled = m.side == 1 && m.price == 100 && m.size == 10 &&
              std::memcmp(m.symbol, "AAPL", 4) == 0;
  }
  check(aFilled,
        "session A gets execution report for its resting sell (side/price/size "
        "correct)");

  f = recvFrame(b);
  bool bFilled = !f.empty() && f[0] == gw::kExecution;
  if (bFilled) {
    const gw::ExecutionMsg m = gw::decode_execution(f.data());
    bFilled = m.side == 0 && m.price == 100 && m.size == 10;
  }
  check(bFilled,
        "session B gets execution report for its crossing buy (side/price/size "
        "correct)");

  printf("--- cancel ownership: B can't cancel A's order ---\n");
  newOrder(a, "MSFT", /*sell*/ 1, 50, 5, /*clientOrderId*/ 2);
  f = recvFrame(a);
  check(!f.empty() && f[0] == gw::kAck,
        "session A gets Ack for MSFT resting sell");
  uint64_t msftOrderId = 0;
  if (!f.empty() && f[0] == gw::kAck) msftOrderId = gw::get_u64(f.data() + 5);

  cancelOrder(b, msftOrderId);
  f = recvFrame(b);
  bool notOwner = !f.empty() && f[0] == gw::kCancelReject &&
                  f[9] == static_cast<uint8_t>(gw::RejectReason::kNotOwner);
  check(notOwner,
        "session B gets CancelReject(kNotOwner) for session A's order");

  printf("--- cancel by the actual owner ---\n");
  cancelOrder(a, msftOrderId);
  f = recvFrame(a);
  check(!f.empty() && f[0] == gw::kCancelAck,
        "session A gets CancelAck for its own order");

  printf("--- self-trade prevention: same session can't cross itself ---\n");
  newOrder(a, "GOOG", /*sell*/ 1, 200, 10, /*clientOrderId*/ 5);
  f = recvFrame(a);
  check(!f.empty() && f[0] == gw::kAck,
        "session A gets Ack for GOOG resting sell");

  newOrder(a, "GOOG", /*buy*/ 0, 200, 10, /*clientOrderId*/ 6);
  f = recvFrame(a);
  check(!f.empty() && f[0] == gw::kAck,
        "session A gets Ack for its own crossing buy (accepted, not filled)");
  // No execution report should follow: the resting sell was self-trade
  // cancelled instead of matched. Confirm by sending a real cross from a
  // different session next and checking it's the one that gets filled.
  newOrder(b, "GOOG", /*sell*/ 1, 200, 10, /*clientOrderId*/ 2);
  f = recvFrame(b);
  check(!f.empty() && f[0] == gw::kAck,
        "session B gets Ack for its own GOOG sell");
  f = recvFrame(a);
  bool stpFilled = !f.empty() && f[0] == gw::kExecution;
  if (stpFilled) {
    const gw::ExecutionMsg m = gw::decode_execution(f.data());
    stpFilled = m.side == 0 && m.price == 200 && m.size == 10;
  }
  check(stpFilled,
        "session A's resting buy fills against session B, not its own earlier "
        "sell");

  printf("--- validation: bad price rejected ---\n");
  newOrder(a, "AAPL", 0, /*price*/ 0, 1, 3);
  f = recvFrame(a);
  bool badPrice = !f.empty() && f[0] == gw::kReject &&
                  f[5] == static_cast<uint8_t>(gw::RejectReason::kBadPrice);
  check(badPrice, "price=0 gets Reject(kBadPrice)");

  printf("--- validation: unknown symbol rejected ---\n");
  newOrder(a, "ZZZZ", 0, 100, 1, 4);
  f = recvFrame(a);
  bool badSymbol =
      !f.empty() && f[0] == gw::kReject &&
      f[5] == static_cast<uint8_t>(gw::RejectReason::kUnknownSymbol);
  check(badSymbol, "unknown symbol gets Reject(kUnknownSymbol)");

  (void)sellOrderId;
  close(a);
  close(b);

  if (gFailures == 0) {
    printf("\nPASS\n");
    return 0;
  }
  printf("\nFAIL: %d check(s) failed\n", gFailures);
  return 1;
}
