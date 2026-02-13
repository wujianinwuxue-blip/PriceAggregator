// test_order_book.cpp
// Unit tests for OrderBook and AggregatedOrderBook classes
// Tests order book management, multi-exchange aggregation, and BBO calculations

#include "../../src/common/OrderBook.h"
#include <gtest/gtest.h>
#include <vector>

using namespace aggregator;

// ============================================================================
// OrderBook Tests (Single Exchange)
// ============================================================================

class OrderBookTest : public ::testing::Test {
protected:
    OrderBook book;
};

TEST_F(OrderBookTest, UpdateBid) {
    book.updateBid(95000.0, 1.5);
    
    const auto& bids = book.getBids();
    EXPECT_EQ(bids.size(), 1);
    EXPECT_DOUBLE_EQ(bids.begin()->first, 95000.0);
    EXPECT_DOUBLE_EQ(bids.begin()->second, 1.5);
}

TEST_F(OrderBookTest, UpdateAsk) {
    book.updateAsk(95010.0, 2.0);
    
    const auto& asks = book.getAsks();
    EXPECT_EQ(asks.size(), 1);
    EXPECT_DOUBLE_EQ(asks.begin()->first, 95010.0);
    EXPECT_DOUBLE_EQ(asks.begin()->second, 2.0);
}

TEST_F(OrderBookTest, RemoveBid) {
    book.updateBid(95000.0, 1.5);
    book.updateBid(94990.0, 2.0);
    EXPECT_EQ(book.getBids().size(), 2);
    
    book.removeBid(95000.0);
    EXPECT_EQ(book.getBids().size(), 1);
}

TEST_F(OrderBookTest, UpdateWithZeroQuantity) {
    book.updateBid(95000.0, 1.5);
    EXPECT_EQ(book.getBids().size(), 1);
    
    book.updateBid(95000.0, 0.0);  // Zero quantity removes
    EXPECT_EQ(book.getBids().size(), 0);
}

TEST_F(OrderBookTest, BidsSortedDescending) {
    book.updateBid(95000.0, 1.0);
    book.updateBid(95010.0, 2.0);
    book.updateBid(94990.0, 3.0);
    
    const auto& bids = book.getBids();
    auto it = bids.begin();
    EXPECT_DOUBLE_EQ(it->first, 95010.0);  // Highest first
    ++it;
    EXPECT_DOUBLE_EQ(it->first, 95000.0);
    ++it;
    EXPECT_DOUBLE_EQ(it->first, 94990.0);  // Lowest last
}

TEST_F(OrderBookTest, AsksSortedAscending) {
    book.updateAsk(95010.0, 1.0);
    book.updateAsk(95000.0, 2.0);
    book.updateAsk(95020.0, 3.0);
    
    const auto& asks = book.getAsks();
    auto it = asks.begin();
    EXPECT_DOUBLE_EQ(it->first, 95000.0);  // Lowest first
    ++it;
    EXPECT_DOUBLE_EQ(it->first, 95010.0);
    ++it;
    EXPECT_DOUBLE_EQ(it->first, 95020.0);  // Highest last
}

TEST_F(OrderBookTest, Clear) {
    book.updateBid(95000.0, 1.0);
    book.updateAsk(95010.0, 1.0);
    
    book.clear();
    
    EXPECT_EQ(book.getBids().size(), 0);
    EXPECT_EQ(book.getAsks().size(), 0);
}

// ============================================================================
// AggregatedOrderBook Tests (Multi-Exchange)
// ============================================================================

class AggregatedOrderBookTest : public ::testing::Test {
protected:
    void SetUp() override {
        agg_book = std::make_unique<AggregatedOrderBook>("BTCUSDT");
    }
    
    std::unique_ptr<AggregatedOrderBook> agg_book;
};

TEST_F(AggregatedOrderBookTest, SingleExchangeUpdate) {
    std::vector<OBPriceLevel> bids = {
        {95000.0, 1.0, "Binance"},
        {94990.0, 2.0, "Binance"}
    };
    std::vector<OBPriceLevel> asks = {
        {95010.0, 1.5, "Binance"},
        {95020.0, 2.5, "Binance"}
    };
    
    agg_book->updateExchangeOrderBook("Binance", bids, asks);
    
    auto consolidated_bids = agg_book->getConsolidatedBids(10);
    EXPECT_EQ(consolidated_bids.size(), 2);
    EXPECT_DOUBLE_EQ(consolidated_bids[0].price, 95000.0);
    EXPECT_EQ(consolidated_bids[0].exchange, "Binance");
}

TEST_F(AggregatedOrderBookTest, MultiExchangeAggregation) {
    // Add Binance data
    agg_book->updateExchangeOrderBook("Binance",
        {{95000.0, 1.0, "Binance"}, {94990.0, 2.0, "Binance"}},
        {{95010.0, 1.0, "Binance"}, {95020.0, 2.0, "Binance"}});
    
    // Add Coinbase data (slightly different prices)
    agg_book->updateExchangeOrderBook("Coinbase",
        {{95005.0, 1.5, "Coinbase"}, {94995.0, 2.5, "Coinbase"}},
        {{95008.0, 1.5, "Coinbase"}, {95018.0, 2.5, "Coinbase"}});
    
    auto consolidated_bids = agg_book->getConsolidatedBids(10);
    
    // Should have 4 bid levels total
    EXPECT_EQ(consolidated_bids.size(), 4);
    
    // Should be sorted by price descending
    EXPECT_DOUBLE_EQ(consolidated_bids[0].price, 95005.0);  // Highest
    EXPECT_EQ(consolidated_bids[0].exchange, "Coinbase");
    EXPECT_DOUBLE_EQ(consolidated_bids[1].price, 95000.0);
    EXPECT_EQ(consolidated_bids[1].exchange, "Binance");
}

TEST_F(AggregatedOrderBookTest, GetBBO) {
    // Add multiple exchanges
    agg_book->updateExchangeOrderBook("Binance",
        {{95000.0, 1.0, "Binance"}},
        {{95010.0, 1.0, "Binance"}});
    
    agg_book->updateExchangeOrderBook("Coinbase",
        {{95005.0, 1.5, "Coinbase"}},  // Better bid
        {{95008.0, 1.5, "Coinbase"}});  // Better ask
    
    agg_book->updateExchangeOrderBook("Kraken",
        {{94995.0, 2.0, "Kraken"}},
        {{95015.0, 2.0, "Kraken"}});
    
    double bid_price, bid_qty, ask_price, ask_qty;
    std::string bid_ex, ask_ex;
    
    ASSERT_TRUE(agg_book->getBBO(bid_price, bid_qty, bid_ex, ask_price, ask_qty, ask_ex));
    
    EXPECT_DOUBLE_EQ(bid_price, 95005.0);
    EXPECT_EQ(bid_ex, "Coinbase");
    EXPECT_DOUBLE_EQ(ask_price, 95008.0);
    EXPECT_EQ(ask_ex, "Coinbase");
}

TEST_F(AggregatedOrderBookTest, EmptyOrderBook) {
    double bid_price, bid_qty, ask_price, ask_qty;
    std::string bid_ex, ask_ex;
    
    EXPECT_FALSE(agg_book->getBBO(bid_price, bid_qty, bid_ex, ask_price, ask_qty, ask_ex));
}

TEST_F(AggregatedOrderBookTest, OnlyBidsNoAsks) {
    agg_book->updateExchangeOrderBook("Binance",
        {{95000.0, 1.0, "Binance"}},
        {});  // No asks
    
    double bid_price, bid_qty, ask_price, ask_qty;
    std::string bid_ex, ask_ex;
    
    EXPECT_FALSE(agg_book->getBBO(bid_price, bid_qty, bid_ex, ask_price, ask_qty, ask_ex));
}

TEST_F(AggregatedOrderBookTest, ConsolidatedDepthLimit) {
    std::vector<OBPriceLevel> bids;
    for (int i = 0; i < 50; i++) {
        bids.emplace_back(95000.0 - i * 10.0, 1.0, "Binance");
    }
    
    agg_book->updateExchangeOrderBook("Binance", bids, {});
    
    auto consolidated_bids = agg_book->getConsolidatedBids(20);
    EXPECT_EQ(consolidated_bids.size(), 20);  // Limited to 20
    
    // Should return top 20 (highest prices)
    EXPECT_DOUBLE_EQ(consolidated_bids[0].price, 95000.0);
    EXPECT_DOUBLE_EQ(consolidated_bids[19].price, 94810.0);
}

TEST_F(AggregatedOrderBookTest, ExchangeOverwrite) {
    // First update
    agg_book->updateExchangeOrderBook("Binance",
        {{95000.0, 1.0, "Binance"}},
        {{95010.0, 1.0, "Binance"}});
    
    auto bids1 = agg_book->getConsolidatedBids(10);
    EXPECT_EQ(bids1.size(), 1);
    
    // Second update (should replace, not append)
    agg_book->updateExchangeOrderBook("Binance",
        {{94995.0, 2.0, "Binance"}},
        {{95015.0, 2.0, "Binance"}});
    
    auto bids2 = agg_book->getConsolidatedBids(10);
    EXPECT_EQ(bids2.size(), 1);  // Still only 1 level
    EXPECT_DOUBLE_EQ(bids2[0].price, 94995.0);  // New price
}

TEST_F(AggregatedOrderBookTest, GetSymbol) {
    EXPECT_EQ(agg_book->getSymbol(), "BTCUSDT");
}

TEST_F(AggregatedOrderBookTest, TimestampUpdates) {
    auto ts1 = agg_book->getTimestamp();
    
    agg_book->updateExchangeOrderBook("Binance",
        {{95000.0, 1.0, "Binance"}},
        {{95010.0, 1.0, "Binance"}});
    
    auto ts2 = agg_book->getTimestamp();
    EXPECT_GT(ts2, ts1);  // Timestamp should increase
}

