#pragma once

#include <cstdint>
#include <cstring>
#include <memory>
#include <type_traits>
#include <vector>

#include <book/order_book.h>
#include <book/trade_listener.h>
#include <simple/simple_order.h>

#include "assume.h"
#include "engine.h"
#include "event.h"
#include "order_book.h"
#include "types.h"

enum class Book : uint8_t { quantcup, liquibook, count };
constexpr size_t BOOK_COUNT = static_cast<size_t>(Book::count);

constexpr const char* BOOK_NAME[BOOK_COUNT] = {"quantcup", "liquibook"};

template <typename F>
decltype(auto) dispatch(Book book, F&& f) {
  switch (book) {
    case Book::quantcup:
      return f(std::integral_constant<Book, Book::quantcup>{});
    case Book::liquibook:
      return f(std::integral_constant<Book, Book::liquibook>{});
    case Book::count:
      break;
  }
  __builtin_unreachable();
}

struct FillSink {
  uint64_t hash = 0;
  uint64_t fill_count = 0;
  uint64_t share_count = 0;

  void Fold(uint32_t price, uint32_t qty) {
    constexpr uint64_t MULTIPLIER = 0x9E3779B97F4A7C15ULL;
    hash = (hash ^ (static_cast<uint64_t>(price) << 32 | qty)) * MULTIPLIER;
    hash ^= hash >> 32;
    ++fill_count;
    share_count += qty;
  }
};

template <Book c_book>
class Adapter;

constexpr size_t MAX_BOOK_COUNT = 65536;

// engine execution() has no context: the symbol field carries the book idx
inline FillSink* ENGINE_SINK_TABLE[MAX_BOOK_COUNT] = {};

// 1 TU per binary includes this header
void execution(t_execution exec) {
  if (exec.side != 0) return;  // fires once per side, fold the buy report
  static_assert(sizeof(Field) == sizeof(uint32_t));
  uint32_t book_idx;
  std::memcpy(&book_idx, exec.symbol.data(), sizeof(book_idx));
  ENGINE_SINK_TABLE[book_idx]->Fold(exec.price, exec.size);
}

template <>
class Adapter<Book::quantcup> {
 public:
  Adapter(uint32_t book_idx, uint32_t order_capacity)
      : state(std::make_unique<State>()) {
    ASSUME(book_idx < MAX_BOOK_COUNT);
    state->handles.resize(order_capacity);
    std::memcpy(state->proto.symbol.data(), &book_idx, sizeof(book_idx));
    state->proto.trader = state->proto.symbol;
    ENGINE_SINK_TABLE[book_idx] = &state->sink;
    Reset();
  }

  void Reset() {
    state->book.initialize();
    state->sink = FillSink{};
  }

  void Add(uint32_t order_idx, Side side, uint32_t price, uint32_t qty) {
    t_order order = state->proto;
    order.side = static_cast<t_side>(side);
    order.price = price;
    order.size = qty;
    state->handles[order_idx] = static_cast<uint32_t>(state->book.limit(order));
  }

  void Cancel(uint32_t order_idx) {
    state->book.cancel(state->handles[order_idx]);
  }

  const FillSink& Fills() const { return state->sink; }

 private:
  struct State {
    // user-provided: value-init would zero the ~44 MB book
    State() {}
    OB::OrderBook book;
    std::vector<uint32_t> handles;
    FillSink sink;
    t_order proto;
  };
  std::unique_ptr<State> state;
};

template <>
class Adapter<Book::liquibook> {
  using SimpleOrder = liquibook::simple::SimpleOrder;
  using LBBook = liquibook::book::OrderBook<SimpleOrder*>;

  struct Listener : liquibook::book::TradeListener<LBBook> {
    FillSink* sink = nullptr;
    void on_trade(const LBBook*, liquibook::book::Quantity qty,
                  liquibook::book::Price price) override {
      sink->Fold(static_cast<uint32_t>(price), static_cast<uint32_t>(qty));
    }
  };

  struct State {
    std::unique_ptr<LBBook> book;
    Listener listener;
    std::vector<SimpleOrder> orders;
    FillSink sink;
  };

 public:
  Adapter(uint32_t, uint32_t order_capacity) : state(std::make_unique<State>()) {
    state->orders.reserve(order_capacity);
    state->listener.sink = &state->sink;
    Reset();
  }

  void Reset() {
    state->book.reset();  // book points into orders: destroy first
    state->orders.clear();
    state->book = std::make_unique<LBBook>();
    state->book->set_trade_listener(&state->listener);
    state->sink = FillSink{};
  }

  void Add(uint32_t order_idx, Side side, uint32_t price, uint32_t qty) {
    ASSUME(order_idx == state->orders.size());
    ASSUME(order_idx < state->orders.capacity());
    SimpleOrder& order =
        state->orders.emplace_back(side == Side::buy, price, qty);
    state->book->add(&order);
  }

  void Cancel(uint32_t order_idx) {
    state->book->cancel(&state->orders[order_idx]);
  }

  const FillSink& Fills() const { return state->sink; }

 private:
  std::unique_ptr<State> state;
};

template <Book c_book>
inline void takeLiquidity(Adapter<c_book>& adapter, const Event& event) {
  const uint64_t share_count_before = adapter.Fills().share_count;
  adapter.Add(event.order_idx, event.side, event.price, event.qty);
  if (adapter.Fills().share_count - share_count_before < event.qty)
    adapter.Cancel(event.order_idx);
}

template <Book c_book>
inline void apply(Adapter<c_book>& adapter, const Event& event) {
  switch (event.kind) {
    case EventKind::add:
      adapter.Add(event.order_idx, event.side, event.price, event.qty);
      return;
    case EventKind::cancel:
      adapter.Cancel(event.order_idx);
      return;
    case EventKind::taker:
      takeLiquidity(adapter, event);
      return;
    case EventKind::count:
      break;
  }
  __builtin_unreachable();
}
