# Performance notes

Only head to head numbers are in [README.md](README.md).
Rows below are engine changes still in the code.

| change tried | why | result | kept |
|---|---|---|---|
| 7 `std::vector` order arena to 3 fixed arrays (`size_`, `trader_`, `next_`) | compiler could not prove stores do not alias vector headers, base pointers reloaded in the match loop | not remeasured with compare_book | yes |
| price level `head` and `tail` merged into one 8 byte `Level` | both written together per price, 8 consecutive levels share a cache line | not remeasured with compare_book | yes |
| touched level list: `push_back` with capacity check to array plus counter, `initialize()` resets touched levels only | skip bounds check on the resting path, skip re-zeroing the 64K ladder | not remeasured with compare_book | yes |
| `t_size` `unsigned long` to `uint32_t`, `t_side` `int` to `uint8_t` (`t_order` 24 B to 16 B) | match the arena element types, fewer bytes per order | not remeasured with compare_book | yes |
| opt-in `OrderBook::setSelfTradeCheck()`, `nullptr` default | unconditional check breaks same trader crosses in `harness/test.cpp` | not remeasured with compare_book, hook unset in `compare/`, correctness in `self_trade_test` | yes |
