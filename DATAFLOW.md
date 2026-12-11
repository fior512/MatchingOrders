# Quantcup Data Flow

Scope: the live standing pipeline only.
gateway.cpp (TCP order entry) -> shard.h (dispatch) -> order_book.cpp/engine.cpp (matching), backed by wal.h (durability).
No benchmark or test harness is covered here.

## Legend

Shapes follow flowchart/DFD convention, not generic boxes.

- stadium `([...])` = external entity / terminator (NIC, client, file)
- rectangle `[...]` = process step
- cylinder `[(...)]` = data store, ring buffer, or arena
- diamond `{...}` = decision
- double-struck rectangle `[[...]]` = predefined process, detailed in another section
- hexagon `{{...}}` = concurrency primitive (atomic, spin-wait, memory fence)

## 1. Global pipeline: NIC to ack/fill

One gateway thread owns every socket, gPending, and the WAL handle.
One shard worker thread does matching only.
Double-struck boxes expand into their own section below.

```mermaid
flowchart TD
  nic1(["NIC: inbound TCP segment"])
  nic1 --> kern["Linux kernel TCP stack reassembles the byte stream into fd's socket buffer"]
  kern --> epw["epoll_wait(gEpollFd, kMaxEvents=64, timeout 5ms)"]

  subgraph gwthread["gateway thread -- single thread, owns every socket, gPending, the WAL handle"]
    epw --> ingress[["Network ingress + framing<br/>(section 2)"]]
    ingress -->|"decoded NewOrderMsg or CancelOrderMsg"| riskgate[["Risk gate + WAL staging<br/>(section 3)"]]
    riskgate -->|"reject: encode_reject / encode_cancel_reject"| sendbuf1[("Session.sendBuf, per fd")]
    riskgate -->|"accepted: wal::Entry staged"| gpending[("gPending: vector of PendingOp<br/>{wal::Entry, fd, clientOrderId}")]

    gpending -->|"once per epoll iteration"| commitp[["commitPending(): WAL commit<br/>(section 4)"]]
    commitp -->|"log full: reject every op in the batch"| sendbuf1
    commitp -->|"durable: apply every op"| applyops["exch.submit(symbolId, order) or<br/>exch.cancel(symbolId, orderid)"]

    applyops --> ackenc["encode_ack() / encode_cancel_ack()"]
    ackenc --> sendbuf1
    applyops -->|"t_order or t_orderid, per shard's Lane"| shardlink[["Sharded dispatch (SPSC)<br/>(section 5)"]]

    applyops -->|"exch.drain(): block until this whole batch is matched"| drainwait{{"spin-wait on processed_ atomic,<br/>acquire order, vs pushed_ target"}}
    drainwait --> drainexec["drainExecutions(): pop at most 8192<br/>ExecReport this iteration"]
    drainexec -->|"gateway-thread-only write"| lastprice[("gLastTradePrice[4]: uint16 per symbol,<br/>read next iteration's price-collar check")]
    drainexec --> execenc["encode_execution()"]
    execenc --> sendbuf1

    sendbuf1 --> flush["queueAndFlush(): send(fd, MSG_NOSIGNAL),<br/>backs up in sendBuf on EAGAIN"]
    flush --> epw
  end

  flush --> nicout(["NIC: outbound TCP segment -- Ack / Reject / CancelAck / Execution"])

  subgraph shardthread["shard worker thread -- pinned to 1 physical core, thread_local t_currentShard"]
    shardlink --> matchcore[["Matching engine, price-time algorithm<br/>(section 6)"]]
    matchcore -->|"t_execution x2 per fill"| execbridge[["execution() -> ExecReport -> gOutbound<br/>(section 7)"]]
  end

  execbridge -.->|"crosses thread boundary, no shared lock"| drainexec
```

Ordering guarantee: a client's Ack is only sent after `exch.drain()` returns.
`drain()` only returns after the shard worker's `processed_` counter (atomic, acquire) reaches the batch's `pushed_` target.
An execution report for an order can never reach the wire before that order's own Ack.
Neither can be sent for a command not yet fsync'd into gateway.wal.

## 2. Network ingress and frame reassembly

Source: gateway.cpp, handleReadable() / Session.
TCP gives a byte stream, not messages.
Session.recvBuf turns arbitrary recv() chunks back into length-prefixed frames.
One session per file descriptor, tracked in gSessions (unordered_map<int,Session>).

```mermaid
flowchart TD
  ev{"epoll event for fd"}
  ev -->|"EPOLLHUP or EPOLLERR"| close1["closeSession(): cancel every<br/>open order, then erase"]
  ev -->|"EPOLLIN"| recvloop["recv(fd, buf[4096], 0) in a loop<br/>until EAGAIN or a short read"]
  recvloop -->|"0 bytes: peer closed"| close1
  recvloop -->|"bytes read"| append["append to Session.recvBuf<br/>(std::vector of uint8_t)"]
  append --> avail{"recvBuf size minus recvPos<br/>at least 2 bytes"}
  avail -->|"no"| waitmore["wait for next EPOLLIN"]
  avail -->|"yes"| lenread["u16 big-endian length prefix<br/>at recvPos, gw::get_u16()"]
  lenread --> full{"full frame arrived:<br/>remaining bytes at least 2 plus len"}
  full -->|"no"| waitmore
  full -->|"yes"| typebyte{"body[0] type tag"}
  typebyte -->|"'N' kNewOrder, 16 bytes"| newmsg["gw::decode_new_order(body):<br/>symbol[4], side u8, price u16, size u32, clientOrderId u32"]
  typebyte -->|"'C' kCancelOrder, 9 bytes"| cxlmsg["gw::decode_cancel_order(body):<br/>exchangeOrderId u64"]
  newmsg --> advance["recvPos += 2 + len, loop to next frame"]
  cxlmsg --> advance
  advance --> avail
  advance -.->|"decoded message"| handoff(["to section 3"])

  ev -->|"EPOLLOUT, sendBuf not drained"| flushout["queueAndFlush(fd, nullptr, 0):<br/>retry send() on the backlog"]
```

| Field | Wire encoding |
|---|---|
| frame | u16 BE length (covers type + payload) then type byte then payload, big-endian, matches gateway_wire.h |
| price | u16 on the wire and in ExecReport, so the gateway only carries prices up to 65535, the engine ladder holds [1, 262142] (t_price u32) |
| Session.sendBuf | appended first, drained by send(), never dropped on a slow client, grows until the socket catches up or the client disconnects |

## 3. Risk gate and WAL staging

Source: gateway.cpp, handleNewOrder() / handleCancel().
Six sequential checks on the accept path only.
A rejected order never enters the WAL, so replay never re-checks it.
Two of the six reserve capacity eagerly, before commit, so two Adds for the same session staged in one batch cannot both slip past a check that only ran once.

```mermaid
flowchart TD
  nm["NewOrderMsg: symbol, side, price, size, clientOrderId"]
  nm --> c1{"findSymbol(): linear scan of 4<br/>fixed symbols, AAPL/MSFT/GOOG/AMZN"}
  c1 -->|"not found"| rj1["reject: kUnknownSymbol"]
  c1 -->|"found, symIdx"| c2{"price at least OB::kMinPrice"}
  c2 -->|"no"| rj2["reject: kBadPrice"]
  c2 -->|"yes"| c3{"size at most kMaxOrderSize<br/>(100,000 units)"}
  c3 -->|"no"| rj3["reject: kMaxOrderSize"]
  c3 -->|"yes"| c4{"price times size at most kMaxNotional<br/>(10,000,000), integer arithmetic"}
  c4 -->|"no"| rj4["reject: kMaxNotional"]
  c4 -->|"yes"| c5{"price-collar: abs(price - gLastTradePrice[symIdx])<br/>at most 10% of gLastTradePrice, integer math"}
  c5 -->|"no, and a last-trade price exists"| rj5["reject: kPriceCollar"]
  c5 -->|"yes, or no trade yet"| c6{"position limit: restingExposure[symIdx]<br/>plus signed size, within plus-or-minus 500,000"}
  c6 -->|"no"| rj6["reject: kPositionLimit"]
  c6 -->|"yes"| c7{"arena cap: gOrdersSubmitted[symIdx]<br/>under kMaxNumOrders (2,000,000)"}
  c7 -->|"no"| rj7["reject: kArenaFull"]
  c7 -->|"yes, reserve now"| reserve["gOrdersSubmitted[symIdx]++;<br/>restingExposure[symIdx] += signed size<br/>(both reserved before commit, not after)"]
  reserve --> mkentry["build wal::Entry{kAdd, symbolId,<br/>t_order{symbol, trader=4 bytes of fd, side, price, size}}"]
  mkentry --> stagepush["gPending.push_back(PendingOp{entry, fd, clientOrderId})"]

  cm["CancelOrderMsg: exchangeOrderId"]
  cm --> o1{"gOrderOwner map has this id"}
  o1 -->|"no"| rjc1["reject: kUnknownOrder"]
  o1 -->|"yes"| o2{"owner fd equals this session's fd"}
  o2 -->|"no"| rjc2["reject: kNotOwner"]
  o2 -->|"yes"| reverse["reverse this order's restingExposure<br/>reservation, erase from Session.openOrders"]
  reverse --> mkentry2["build wal::Entry{kCancel, symbolId, orderid}"]
  mkentry2 --> stagepush2["gPending.push_back(PendingOp{entry, fd, 0})"]

  rj1 & rj2 & rj3 & rj4 & rj5 & rj6 & rj7 & rjc1 & rjc2 --> sendreject(["queueAndFlush: Reject/CancelReject frame"])
  stagepush -.->|"end of epoll iteration"| commitcall[["commitPending() -> section 4"]]
  stagepush2 -.->|"end of epoll iteration"| commitcall
```

Position-limit accounting is a stated approximation, not a bug.
A partially or fully filled resting order still counts at its full original size until explicitly cancelled.
t_execution carries no order id (gateway_wire.h's ExecutionMsg comment), so a fill cannot be correlated back to the order it filled.
Conservative in the safe direction, never under-restrictive.

## 4. WAL group commit and crash recovery

Source: wal/wal.h, Wal::commit() / Wal::replay().
Logs commands, never executions.
Matching is fully deterministic: fixed arena, monotonic order id, FIFO per price level, no clock or RNG in the matching path.
Replaying the same command sequence into a fresh book reproduces it exactly.
One write() plus one fdatasync() per batch, not per order.

```mermaid
flowchart TD
  filelayout[("gateway.wal file layout:<br/>[8-byte header: durable entry count][fallocate'd data region, 256 MB]")]

  batch[("vector of wal::Entry, staged in memory this iteration:<br/>{EntryType kAdd or kCancel, symbolId, t_order or t_orderid}")]
  batch --> cap{"writeOffset_ plus batch bytes<br/>within capacityBytes_"}
  cap -->|"no: log full, no dynamic growth"| commitfail["return false to commitPending():<br/>reject every op in this batch"]
  cap -->|"yes"| pwdata["pwrite(): batch bytes at<br/>offset = kHeaderBytes + writeOffset_"]
  pwdata --> syncflag{"sync flag (QC_WAL_SYNC, default on)"}
  syncflag -->|"on"| fs1["fdatasync(): data durable on disk"]
  syncflag -->|"off, QC_WAL_SYNC=0"| skip1["skip -- measures durability's own cost,<br/>data is written but not guaranteed synced"]
  fs1 --> incr["durableEntries_ += batch.size()"]
  skip1 --> incr
  incr --> pwhdr["pwrite(): 8-byte header at offset 0<br/>with the new durable count"]
  pwhdr --> syncflag2{"sync flag"}
  syncflag2 -->|"on"| fs2["fdatasync(): header durable"]
  syncflag2 -->|"off"| skip2["skip"]
  fs2 --> committed["return true: batch is durable,<br/>safe for commitPending() to apply"]
  skip2 --> committed
  pwdata -.-> filelayout
  pwhdr -.-> filelayout

  subgraph recovery["startup, before exch.start()"]
    openf["Wal::open(): pread header, or write a zero<br/>header + fallocate on a fresh file"] --> readhdr["durableCount from header"]
    readhdr --> preadall["pread durableCount times sizeof(Entry)<br/>bytes from the data region, in one read loop"]
    preadall -->|"per entry, log order"| visitcb["visit(entry): gateway.cpp calls<br/>exch.submit()/exch.cancel() directly,<br/>no client connection involved"]
    visitcb -->|"symbol would exceed kMaxNumOrders"| stopearly["stop early: fail startup rather<br/>than silently truncate"]
  end
```

Header update is deliberately last.
If a crash lands between the data fdatasync and the header fdatasync, replay sees the old count and does not replay the half-written batch, rather than replaying one whose sync may not have landed.
The header exists because raw file size is inflated by fallocate and cannot answer "how much is real data".
An early version used lseek(SEEK_END) for that and replayed 101,001 zero-filled garbage entries from the unwritten tail on the first crash-recovery test.

## 5. Sharded dispatch: lock-free handoff to the matching core

Source: sharding/shard.h, ShardedExchange / Shard / SpscBatchQueue.
One shard per physical core, one OrderBook per symbol it owns, zero shared state between shards.
The gateway runs 1 shard; this mechanism is what still applies if it were N.
The queue is a batch-transfer Vyukov SPSC ring: one release store publishes a whole batch, one acquire load consumes it, no per-message atomic traffic between the two cores.

```mermaid
flowchart TD
  submitcall["exch.submit(symbolId, order) or<br/>exch.cancel(symbolId, orderid)"]
  submitcall --> route[("route_[symbolId]: SymbolRoute{shard pointer,<br/>bookId, laneId, localCounter}, alignas 64 bytes<br/>-- 1 symbol per cache line so producers on<br/>adjacent shards never ping-pong the same line")]
  route --> pack["orderid = pack(bookId, localId):<br/>bookId in high 32 bits, localId in low 32 --<br/>2 symbols on 1 shard still get distinct ids"]
  route --> cmdbuild["build Command{Add or Cancel or Reset,<br/>bookId, union of t_order / t_orderid} -- 32 bytes"]
  cmdbuild --> lanebatch[("Lane.batch[256]: single-writer array,<br/>this producer thread owns it exclusively")]
  lanebatch --> full2{"batch count reached<br/>kBatchSize = 256"}
  full2 -->|"no: buffer locally"| return1["return to caller, no syscall,<br/>no cross-core traffic yet"]
  full2 -->|"yes, or forced by drain()/stop()"| flushcall["flush(): Lane.queue.publish(batch, count)"]

  flushcall --> ring[("SpscBatchQueue of Command, capacity 2 to the 21:<br/>fixed array, producer_pos_ and consumer_pos_<br/>as separate cache-line-aligned atomics")]
  ring -->|"release store on producer_pos_"| pushed[("Lane.pushed: atomic uint64,<br/>relaxed increment, read by drain()")]

  subgraph worker2["shard worker thread, pinned core, run() loop"]
    ring -->|"acquire load on producer_pos_,<br/>consume() copies up to kBatchSize Commands"| dispatch2{"Command.type"}
    dispatch2 -->|"Add"| dolimit[["OrderBook::limit(order)<br/>section 6"]]
    dispatch2 -->|"Cancel"| docancel["OrderBook::cancel(orderid):<br/>size_[id] = 0, level live count and index<br/>updated by tracked variants (section 6)"]
    dispatch2 -->|"Reset"| doreset["OrderBook::initialize():<br/>unused by gateway.cpp"]
    dolimit --> processed[("processed_: atomic uint64,<br/>release store after each drained batch")]
    docancel --> processed
    doreset --> processed
  end

  processed -.->|"gateway thread's drain(): spin-wait<br/>until processed_ (acquire) equals pushed_ target"| drainret(["exch.drain() returns to gateway thread"])
```

| Constant | Value | Why |
|---|---|---|
| kBatchSize | 256 | amortizes per-message SPSC traffic across N shards and lanes |
| kQueueCapacity | 2^21 | holds tens of full-feed replays queued at once, costs virtual memory, not touched pages |

## 6. Matching engine internals: price-time priority

Source: engine/order_book.h, engine/order_book.cpp, engine/level_index.h, OrderBook::limit() / cancel().
Flat arrays indexed by price and by order id, plus a LevelIndex that answers "best live price level" per side.
`BasicOrderBook<LevelIndex>` is a template: the variant is fixed at compile time (`-DOB_LEVEL_INDEX=<variant>`, default `bitmap3`), `OrderBook` is the alias of the default.
Cancellation is lazy: the entry stays FIFO-linked and is skipped when its size is zero.
Per-variant measurements: [PERFORMANCE.md](PERFORMANCE.md) section (a).

Key flip: one key space for both sides, best level = largest key, key 0 = no level.

| side | key | best |
|---|---|---|
| bid | price | highest price |
| ask | kMaxPrice - price | lowest price |

`KeyOf<side>` is an involution, so it also maps key back to price.

```mermaid
flowchart TD
  inorder["t_order: symbol, trader, side, price u32, size"]
  inorder --> sidecheck{"side"}
  sidecheck -->|"0, buy: Execute bid, match against ask_"| limitkey
  sidecheck -->|"1, sell: Execute ask, match against bid_"| limitkey
  limitkey["limit_key = KeyOf(price) on the resting side, at least 1"]

  limitkey --> nextq{"key = index.Next(levels, limit_key)<br/>key at least limit_key"}
  nextq -->|"no level crosses"| rest
  nextq -->|"yes: p = KeyOf(key)"| levelentry["Level at p: head, tail<br/>(PlainLevel 8 bytes, CountedLevel 16 bytes<br/>with live count)"]

  levelentry --> walkfifo["walk id = head, then id = next_[id]<br/>(uint32 arena arrays: size_[], trader_[], next_[])"]
  walkfifo --> stpcheck{{"s_selfTradeCheck(incoming.trader, resting.trader)<br/>static fn pointer, opt-in, gateway.cpp sets it<br/>to compare the 4 trader bytes (== session fd)"}}
  stpcheck -->|"true: prevent"| stpcancel["size_[id] = 0, live count decremented (tracked)<br/>no fill, no notification to that session"]
  stpcheck -->|"false or unset (default)"| fillcheck{"resting size vs remaining incoming size"}
  stpcancel --> fillcheck

  fillcheck -->|"resting size under remaining: fully consumed"| execa["executeTrade(price = resting price p)"]
  execa --> consume["tracked: live -= 1, size_[id] = 0<br/>remaining -= resting size; id = next_[id]"]
  consume --> walkfifo
  walkfifo -->|"id == 0: level exhausted"| settle0["SettleLevel(next_head = 0):<br/>tracked: head = tail = 0, index.Erase(key)<br/>implicit: head = 0, tail = 0"]
  settle0 --> nextq

  fillcheck -->|"resting size at least remaining: incoming fully filled"| execb["executeTrade(price = resting price p)"]
  execb --> partial{"resting size over remaining"}
  partial -->|"yes"| shrink["size_[id] -= remaining, entry stays"]
  partial -->|"no"| consume2["tracked: live -= 1, size_[id] = 0<br/>id = next_[id]"]
  shrink --> settle1["SettleLevel(next_head = id):<br/>tracked: live == 0 drops the level from the index<br/>else head = id"]
  consume2 --> settle1
  settle1 --> done(["return ++curOrderID_"])

  rest["remainder rests: id = ++curOrderID_;<br/>size_[id] = size; trader_[id] = trader"]
  rest --> append["AppendOrder(own ladder, price, id):<br/>tail append to the FIFO"]
  append --> touched["empty level: record price in touched[]<br/>so initialize() resets only dirtied levels"]
  append --> indexins["tracked: slot_[id] = price | ask bit,<br/>live += 1, index.Insert(KeyOf(price)) when live was 0<br/>implicit: index.Insert(key) raises best_key"]

  execa -->|"symbol, buyTrader, sellTrader, price, size"| exectrade2["executeTrade(): 2 calls to execution(),<br/>side 0 = buy report, side 1 = sell report"]
  execb --> exectrade2
```

LevelIndex contract: `Reset()`, `Insert(key)`, `Erase(key)`, `Max()`, `Next<side>(levels, limit_key)`.
`Next` returns the largest live key, the caller crosses iff `Next >= limit_key`.

| membership | variants | `Next` | cancel |
|---|---|---|---|
| implicit | `flat_scan` | walks `best_key` down tick by tick over levels with `head == 0`, stores the new bound | `size_[id] = 0` only |
| tracked | `bitmap3`, `sorted_vector`, `root_range`, `rbtree`, `root_eytzinger`, `root_eytzinger_prefetch`, `root_tern_global`, `root_tern_subtree`, `root_tern_global_branchy`, `root_stree16` | equals `Max()` | `size_[id] = 0`, `slot_[id]` finds the level, `live` decrement, `index.Erase(key)` when `live` reaches 0 |

| variant | `KeyIndex` structure |
|---|---|
| `flat_scan` | one `best_key` upper bound |
| `bitmap3` | 3 level bitmap of 64 bit words (`l2` 1 word, `l1` 64, `l0` 4096), `Max` = 3 `lzcnt` |
| `sorted_vector` | ascending `uint32` keys, best at the end |
| `root_range` and 6 `root_*` variants | 2 level B+tree: blocks of 32 sorted keys, top array of block minimums searched by a `TopSearch` structure (`engine/top_search.h`) |
| `rbtree` | `std::set<uint32_t>` |

| data structure | shape | sizing |
|---|---|---|
| size_[] / trader_[] / next_[] / slot_[] | parallel flat C arrays indexed by order id, `slot_` written by tracked variants only | kMaxNumOrders = 2,000,000 per symbol, 4 bytes per element for `size_`, `next_`, `slot_` |
| bid_.level[] / ask_.level[] | `PlainLevel{head, tail}` (implicit) or `CountedLevel{head, tail, live, pad}` (tracked) per price, indexed directly by price | kNumPricePoints = 262144 entries, usable prices [1, kMaxPrice - 1], kMaxPrice = kNumPricePoints - 1 (empty ask sentinel) |
| bid_.index / ask_.index | `KeyIndex<LevelIndex>` per side | per variant |
| touched[] / nTouched | levels dirtied this run, reset lazily instead of a full ladder memset | sized to kMaxNumOrders, unconditionally safe |

Audit queries: `BestBid()` (empty = 0), `BestAsk()` (empty = kMaxPrice), `DepthAt(price, side)`.
Tracked variants read `KeyOf(index.Max())`, `flat_scan` scans down from `best_key` with `levelHasLive`.

### 6.1 Native path (meb adapter)

Source: `engine/order_flow.h`, `engine/client_map.h`, `engine/order_book_impl.h`, `meb/adapter.cpp`.
Same `Match` loop as `limit()`, the `Taker` policy differs: `LegacyTaker` calls `execution()`, `NativeTaker<Sink>` emits `OB::Report` through `Sink::Emit`.
Never mixed with `limit()` and `cancel()` on one book (`InitializeNative` instead of `initialize`).
Native FIFOs are doubly linked (`prev_[]`), cancel unlinks eagerly and a consumed or cancelled id goes back to a LIFO free list chained through `next_[]`, so live ids stay below `max_live_count`.
Native rests record no `touched[]` level, `InitializeNative` clears both ladders in full.

| file | content |
|---|---|
| `order_flow.h` | `Flow`, `Side`, `Tif`, `Order`, `ReportType`, `Report` (64 B, field for field `me_report_t`) |
| `client_map.h` | `ClientMap`: resting client id to arena slot, open addressing, backward shift erase, load at most 1/2, `failLoud` on overflow or duplicate key |
| `order_book_impl.h` | `NewOrder`, `Cancel`, `Modify`, `MatchNative`, `RestNative`, `RemoveResting` |
| `meb/adapter.cpp` | `engine_on_*` forward to the book, `TransportSink::Emit` copies `Report` to `me_report_t` and pushes, `engine_prebuild` marshals `Order` before the timed window |

```mermaid
flowchart TD
  neworder["NewOrder(order, sink)"] --> ack["Emit order_ack"]
  ack --> matchn["MatchNative: Emit trade per fill,<br/>client_map.Erase(maker) when consumed"]
  matchn --> remain{"remaining"}
  remain -->|"0"| fin(["return"])
  remain -->|"over 0, gtc"| restn["RestNative: id = AllocId (free list, else bump), client_id_[id], prev_[id],<br/>AppendOrder, client_map.Insert"]
  remain -->|"over 0, ioc"| iocres["Emit cancel_ack, qty = remaining"]
  restn -->|"map full, id already resting"| dead(["failLoud: abort"])

  cancelop["Cancel(sequence, client_id, sink)"] --> findc{"client_map.Find"}
  findc -->|"absent"| crej["Emit cancel_reject"]
  findc -->|"present"| rmc["RemoveResting: unlink from FIFO via prev_/next_, FreeId.<br/>EraseAt, Emit cancel_ack"]

  modifyop["Modify(order, sink)"] --> findm{"Find, price in range"}
  findm -->|"no"| mrej["Emit modify_reject"]
  findm -->|"yes"| rmm["RemoveResting, EraseAt, MatchNative, RestNative of remainder, Emit modify_ack"]
```

## 7. Execution report path: crossing the thread boundary

Source: gateway.cpp, execution() / ExecReport / gOutbound.
The matching thread must never touch a socket, a stalled client would stall matching.
execution() is the one function order_book.cpp calls on every fill.
gateway.cpp's definition of it is the only sanctioned bridge between the two threads.
It carries no order id: a stated protocol gap, a session with 2 live orders on the same symbol at the same price cannot tell which one a given report belongs to.

```mermaid
flowchart TD
  subgraph shardside["shard worker thread"]
    fillmade["OrderBook::limit() produces a fill"] --> execcall["execution(t_execution exec):<br/>symbol, trader (4 bytes = originating fd), side, price, size"]
    execcall --> buildrep["build ExecReport{fd, symbol, side, price, size}<br/>-- fd recovered via memcpy from exec.trader"]
    buildrep --> pushloop{{"gOutbound.push(rep): Vyukov SPSC,<br/>per-slot seq atomic, spin_pause() and retry<br/>on full rather than block"}}
  end

  pushloop --> outq[("gOutbound: SpscQueue of ExecReport,<br/>capacity 65,536")]

  subgraph gwside["gateway thread"]
    outq -->|"pop(), up to 8192 per epoll iteration"| drainfn["drainExecutions()"]
    drainfn --> updateprice["gLastTradePrice[symIdx] = rep.price --<br/>the only writer; read by next order's<br/>price-collar check"]
    drainfn --> lookup["gSessions.find(rep.fd)"]
    lookup -->|"session still open"| encodefn["gw::encode_execution(): symbol, side, price, size"]
    lookup -->|"session already closed"| dropit["drop silently -- nobody left to notify"]
    encodefn --> sendq["queueAndFlush(): append to Session.sendBuf, send()"]
  end
```

Single-writer discipline: gLastTradePrice is written only inside drainExecutions(), which runs exclusively on the gateway thread.
The shard worker thread that calls execution() never reads or writes it directly.
Crossing back happens only through the gOutbound queue, never through shared mutable state.

## 8. Hot-path skeleton code

Trimmed to the algorithmic core of each stage above.
Validation, error paths and includes cut where they don't change the mechanism.
Real function and variable names kept as-is for cross-reference with the sections above.

### 8.1 Frame reassembly (gateway.cpp)

```cpp
// One recv() drain per EPOLLIN, then split the accumulated bytes into
// length-prefixed frames. A frame straddling two recv() calls just waits
// for the next EPOLLIN, recvPos never rewinds past a partial frame.
void handleReadable(OB::ShardedExchange& exch, int fd, const uint32_t symbolIds[kNumSymbols]) {
  Session& s = gSessions[fd];
  uint8_t buf[4096];
  for (;;) {
    const ssize_t got = recv(fd, buf, sizeof(buf), 0);
    if (got > 0) {
      s.recvBuf.insert(s.recvBuf.end(), buf, buf + got);
      if (got < static_cast<ssize_t>(sizeof(buf))) break;  // socket drained for now
      continue;
    }
    if (got == 0) { closeSession(exch, fd); return; }        // peer closed
    if (errno == EAGAIN || errno == EWOULDBLOCK) break;
    closeSession(exch, fd); return;
  }

  while (s.recvBuf.size() - s.recvPos >= 2) {
    const uint16_t len = gw::get_u16(s.recvBuf.data() + s.recvPos);
    if (s.recvBuf.size() - s.recvPos < 2u + len) break;      // frame not fully arrived
    const uint8_t* body = s.recvBuf.data() + s.recvPos + 2;
    if (body[0] == gw::kNewOrder)      handleNewOrder(s, body, symbolIds);
    else if (body[0] == gw::kCancelOrder) handleCancel(s, body);
    s.recvPos += 2 + len;
  }
  s.recvBuf.erase(s.recvBuf.begin(), s.recvBuf.begin() + s.recvPos);  // compact
  s.recvPos = 0;
}
```

### 8.2 Risk gate (gateway.cpp)

```cpp
// 6 checks, cheapest/state-free first. Reservations (gOrdersSubmitted,
// restingExposure) happen at validation time, not at commit time, so 2
// Adds for 1 session staged in the same batch each see the other's claim.
void handleNewOrder(Session& s, const uint8_t* body, const uint32_t symbolIds[kNumSymbols]) {
  const gw::NewOrderMsg m = gw::decode_new_order(body);

  const int symIdx = findSymbol(m.symbol);
  if (symIdx < 0)                                    return reject(s, m, kUnknownSymbol);
  if (m.price < OB::kMinPrice)                        return reject(s, m, kBadPrice);
  if (m.size > kMaxOrderSize)                         return reject(s, m, kMaxOrderSize);
  if (uint64_t(m.price) * m.size > kMaxNotional)       return reject(s, m, kMaxNotional);

  const uint16_t lastPrice = gLastTradePrice[symIdx];
  if (lastPrice > 0) {
    const int64_t diff  = int64_t(m.price) - int64_t(lastPrice);
    const int64_t limit = int64_t(lastPrice) * kPriceCollarPct / 100;
    if (diff > limit || -diff > limit)                return reject(s, m, kPriceCollar);
  }

  const int64_t delta = m.side == 0 ? int64_t(m.size) : -int64_t(m.size);
  if (std::abs(s.restingExposure[symIdx] + delta) > kPositionLimit)
                                                       return reject(s, m, kPositionLimit);
  if (gOrdersSubmitted[symIdx] >= uint32_t(OB::kMaxNumOrders))
                                                       return reject(s, m, kArenaFull);

  ++gOrdersSubmitted[symIdx];                 // reserved now, not at commit
  s.restingExposure[symIdx] += delta;         // reserved now, not at commit

  wal::Entry entry{};
  entry.type = wal::EntryType::kAdd;
  entry.symbolId = symbolIds[symIdx];
  entry.order = { makeSymbolField(kSymbols[symIdx]), m.side, m.price, m.size };
  std::memcpy(entry.order.trader.data(), &s.fd, 4);  // fd doubles as the routing tag
  gPending.push_back(PendingOp{entry, s.fd, m.clientOrderId});
}
```

### 8.3 WAL group commit (wal.h)

```cpp
// 1 write() + 1 fdatasync() for the whole staged batch, then 1 more
// write()+fdatasync() to publish the new durable count. Header last: a
// crash between the two syncs loses the batch, never exposes a torn one.
bool Wal::commit(const std::vector<Entry>& batch, bool sync) {
  if (batch.empty()) return true;
  const size_t bytes = batch.size() * sizeof(Entry);
  if (writeOffset_ + bytes > capacityBytes_) return false;  // log full, no growth

  size_t written = 0;
  const uint8_t* src = reinterpret_cast<const uint8_t*>(batch.data());
  while (written < bytes) {
    const ssize_t n = pwrite(fd_, src + written, bytes - written,
                              kHeaderBytes + writeOffset_ + written);
    if (n <= 0) return false;
    written += size_t(n);
  }
  if (sync && fdatasync(fd_) != 0) return false;

  durableEntries_ += batch.size();
  if (pwrite(fd_, &durableEntries_, kHeaderBytes, 0) != ssize_t(kHeaderBytes)) return false;
  if (sync && fdatasync(fd_) != 0) return false;

  writeOffset_ += bytes;
  return true;
}
```

### 8.4 Sharded dispatch: SPSC batch queue (spsc_queue.h, shard.h)

```cpp
// Batch publish: 1 release store for N messages, not N release stores.
// Matters when producer and consumer run on different cores: per-message
// seq counters would ping-pong the cache line for every single order.
template <typename T, uint32_t Capacity>
class SpscBatchQueue {
  bool publish(const T* src, uint32_t n) {
    const uint64_t pos  = producer_pos_.load(std::memory_order_relaxed);
    const uint64_t used = pos - consumer_pos_.load(std::memory_order_acquire);
    if (used + n > Capacity) return false;                  // full
    for (uint32_t i = 0; i < n; ++i) buffer_[(pos + i) & (Capacity - 1)] = src[i];
    producer_pos_.store(pos + n, std::memory_order_release); // publish, 1 store for all n
    return true;
  }

  bool consume(T* dst, uint32_t n) {
    const uint64_t pos = consumer_pos_.load(std::memory_order_relaxed);
    if (producer_pos_.load(std::memory_order_acquire) - pos < n) return false;  // empty
    for (uint32_t i = 0; i < n; ++i) dst[i] = buffer_[(pos + i) & (Capacity - 1)];
    consumer_pos_.store(pos + n, std::memory_order_release); // ack, 1 store for all n
    return true;
  }
  alignas(64) std::atomic<uint64_t> producer_pos_{0};
  alignas(64) std::atomic<uint64_t> consumer_pos_{0};
  alignas(64) T buffer_[Capacity];
};

// Producer side: buffer 256 Commands locally, 1 publish() per full batch.
void Shard::submitOrder(uint32_t laneId, uint32_t bookId, const t_order& order) {
  Lane& lane = laneOf(laneId);
  lane.batch[lane.count++] = Command{Command::Add, bookId, order};
  if (lane.count == kBatchSize) flush(laneId);
}
void Shard::flush(uint32_t laneId) {
  Lane& lane = laneOf(laneId);
  if (lane.count == 0) return;
  while (!lane.queue.publish(lane.batch, lane.count)) cputopo::spin_pause();
  lane.pushed.fetch_add(lane.count, std::memory_order_relaxed);
  lane.count = 0;
}

// Worker side: drain 1 lane's worth, dispatch by Command.type.
bool Shard::drainLane(Lane& lane, Command* buf) {
  const uint64_t avail = lane.queue.size();
  if (avail == 0) return false;
  const uint32_t take = uint32_t(std::min<uint64_t>(avail, kBatchSize));
  lane.queue.consume(buf, take);
  for (uint32_t i = 0; i < take; ++i) {
    OrderBook& book = *books_[buf[i].bookId];
    if      (buf[i].type == Command::Add)    book.limit(buf[i].order);
    else if (buf[i].type == Command::Cancel) book.cancel(buf[i].orderid);
    else                                      book.initialize();
  }
  processed_.fetch_add(take, std::memory_order_release);
  return true;
}
```

### 8.5 Matching engine: price-time Execute() (order_book.cpp)

```cpp
// Next() returns the best live key at or above limit_key (tracked: Max(),
// flat_scan: walks empty ticks down from best_key). A level is dropped from
// the index by SettleLevel() as soon as it holds no live order.
template <LevelIndex c_index>
template <Side c_side>
t_orderid BasicOrderBook<c_index>::Execute(const t_order& order) {
  constexpr Side c_resting = c_side == Side::bid ? Side::ask : Side::bid;
  SideLadder& book = c_side == Side::bid ? ask_ : bid_;   // matched ladder
  SideLadder& own  = c_side == Side::bid ? bid_ : ask_;   // rests here

  const uint32_t price_key = KeyOf<c_resting>(order.price);
  const uint32_t limit_key = price_key != 0 ? price_key : 1;
  t_size orderSize = order.size;

  for (;;) {
    const uint32_t key = book.index.template Next<c_resting>(book.level, limit_key);
    if (key < limit_key) break;                            // nothing crosses

    const t_price p = KeyOf<c_resting>(key);               // trade price = resting price
    Level& lvl = book.level[p];
    uint32_t id = lvl.head;
    while (id != 0) {
      if (s_selfTradeCheck != nullptr && s_selfTradeCheck(order.trader, trader_[id])) {
        if constexpr (c_tracked) lvl.live -= size_[id] != 0;
        size_[id] = 0;                                     // lazy-cancel the resting side
      }
      const uint32_t sz = size_[id];
      if (sz < orderSize) {                                // resting entry fully consumed
        executeTrade(order.symbol, order.trader, trader_[id], p, sz);   // sides swapped for Side::ask
        orderSize -= sz;
        if constexpr (c_tracked) { lvl.live -= sz != 0; size_[id] = 0; }
        id = next_[id];
      } else {                                             // incoming order fully filled
        executeTrade(order.symbol, order.trader, trader_[id], p, orderSize);
        if (sz > orderSize) size_[id] = sz - orderSize;    // resting entry survives, shrunk
        else { if constexpr (c_tracked) { lvl.live -= sz != 0; size_[id] = 0; } id = next_[id]; }
        SettleLevel(book, lvl, key, id);
        return ++curOrderID_;
      }
    }
    SettleLevel(book, lvl, key, 0);                        // level exhausted
  }

  const uint32_t id = ++curOrderID_;                       // remainder rests on own side
  size_[id] = orderSize; trader_[id] = order.trader;
  AppendOrder<c_side>(own, order.price, id);               // tracked: live++, Insert on first live order
  return id;
}

template <LevelIndex c_index>
void BasicOrderBook<c_index>::SettleLevel(SideLadder& ladder, Level& lvl, uint32_t key, uint32_t next_head) {
  if constexpr (c_tracked) {
    if (lvl.live == 0) { lvl.head = 0; lvl.tail = 0; ladder.index.Erase(key); return; }
    lvl.head = next_head;
  } else {
    lvl.head = next_head;
    if (next_head == 0) lvl.tail = 0;
  }
}
```

### 8.6 Execution report bridge (spsc_queue.h, gateway.cpp)

```cpp
// Per-message SPSC (not batched, unlike section 8.4): fills arrive one
// at a time from deep inside limit()'s matching loop, there is no
// natural batch boundary to wait for before crossing threads.
void execution(t_execution exec) {
  ExecReport rep;
  std::memcpy(&rep.fd, exec.trader.data(), 4);   // fd was stashed here at order-accept time
  std::memcpy(rep.symbol, exec.symbol.data(), 4);
  rep.side = exec.side; rep.price = exec.price; rep.size = exec.size;
  while (!gOutbound.push(rep)) cputopo::spin_pause();  // never blocks matching on the network
}

// gateway thread, once per epoll iteration, after WAL commit + exch.drain().
void drainExecutions() {
  ExecReport rep;
  int drained = 0;
  while (drained < kMaxDrainPerLoop && gOutbound.pop(rep)) {
    const int symIdx = findSymbol(rep.symbol);
    if (symIdx >= 0) gLastTradePrice[symIdx] = rep.price;  // single writer, gateway thread only
    auto it = gSessions.find(rep.fd);
    if (it != gSessions.end()) {
      uint8_t out[16];
      gw::encode_execution(out, {rep.symbol, rep.side, rep.price, rep.size});
      queueAndFlush(it->second, out, gw::kExecutionLen + 2);
    }
    ++drained;
  }
}
```
