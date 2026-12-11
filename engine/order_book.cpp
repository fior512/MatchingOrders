#include "order_book_impl.h"

namespace OB {
template class BasicOrderBook<LevelIndex::flat_scan>;
template class BasicOrderBook<LevelIndex::bitmap3>;
template class BasicOrderBook<LevelIndex::sorted_vector>;
template class BasicOrderBook<LevelIndex::root_range>;
template class BasicOrderBook<LevelIndex::rbtree>;
template class BasicOrderBook<LevelIndex::root_eytzinger>;
template class BasicOrderBook<LevelIndex::root_eytzinger_prefetch>;
template class BasicOrderBook<LevelIndex::root_tern_global>;
template class BasicOrderBook<LevelIndex::root_tern_subtree>;
template class BasicOrderBook<LevelIndex::root_tern_global_branchy>;
template class BasicOrderBook<LevelIndex::root_stree16>;
}  // namespace OB
