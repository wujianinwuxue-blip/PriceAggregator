// test_volume_bands.cpp
// Unit tests for volume band calculations
// Tests weighted average price calculations for target notional values

#include "../../src/common/OrderBook.h"
#include <gtest/gtest.h>

using namespace aggregator;

class VolumeBandsTest : public ::testing::Test {
protected:
    void SetUp() override {
        book = std::make_unique<AggregatedOrderBook>("BTCUSDT");
        
        // Setup standard order book with known liquidity
        std::vector<OBPriceLevel> bids = {
            {95000.0, 1.0, "Binance"},   // 95k notional
            {94990.0, 2.0, "Binance"},   // 190k notional
            {94980.0, 3.0, "Binance"},   // 285k notional
            {94970.0, 4.0, "Binance"},   // 380k notional
            {94960.0, 5.0, "Binance"},   // 475k notional
            {94950.0, 10.0, "Binance"},  // 950k notional
        };
        std::vector<OBPriceLevel> asks = {
            {95010.0, 1.0, "Binance"},
            {95020.0, 2.0, "Binance"},
            {95030.0, 3.0, "Binance"},
            {95040.0, 4.0, "Binance"},
            {95050.0, 5.0, "Binance"},
            {95060.0, 10.0, "Binance"},
        };
        
        book->updateExchangeOrderBook("Binance", bids, asks);
    }
    
    std::unique_ptr<AggregatedOrderBook> book;
};

TEST_F(VolumeBandsTest, SmallNotional_100k) {
    auto result = book->calculateVolumeBand(100000.0);
    
    // Should take 1.0 @ 95000 (95k) + 0.05263 @ 94990 (5k) = 100k
    EXPECT_GT(result.bid_volume, 1.0);
    EXPECT_LT(result.bid_volume, 1.1);
    
    // Weighted average price should be close to 95000
    EXPECT_GT(result.bid_price, 94990.0);
    EXPECT_LT(result.bid_price, 95000.0);
    
    // Same logic for asks
    EXPECT_GT(result.ask_volume, 1.0);
    EXPECT_LT(result.ask_volume, 1.1);
}

TEST_F(VolumeBandsTest, MediumNotional_500k) {
    auto result = book->calculateVolumeBand(500000.0);
    
    // Should take 1+2+3 = 6 BTC (570k notional), needs 5.26 BTC for 500k
    EXPECT_GT(result.bid_volume, 5.0);
    EXPECT_LT(result.bid_volume, 6.0);
    
    EXPECT_GT(result.bid_price, 94970.0);
    EXPECT_LT(result.bid_price, 94990.0);
}

TEST_F(VolumeBandsTest, LargeNotional_1M) {
    auto result = book->calculateVolumeBand(1000000.0);
    
    // Should take 1+2+3+4+5 = 15 BTC (1425k notional), needs ~10.5 BTC for 1M
    EXPECT_GT(result.bid_volume, 10.0);
    EXPECT_LT(result.bid_volume, 11.0);
}

TEST_F(VolumeBandsTest, ExceedsAvailableLiquidity) {
    auto result = book->calculateVolumeBand(10000000.0);  // 10M USD
    
    // Total available: 1+2+3+4+5+10 = 25 BTC @ various prices
    EXPECT_GT(result.bid_volume, 24.0);
    EXPECT_LT(result.bid_volume, 26.0);
    
    // Price should be weighted average of all levels
    EXPECT_GT(result.bid_price, 94950.0);
    EXPECT_LT(result.bid_price, 95000.0);
}

TEST_F(VolumeBandsTest, ZeroNotional) {
    auto result = book->calculateVolumeBand(0.0);
    
    EXPECT_DOUBLE_EQ(result.notional_value, 0.0);
    EXPECT_DOUBLE_EQ(result.bid_volume, 0.0);
    EXPECT_DOUBLE_EQ(result.ask_volume, 0.0);
}

TEST_F(VolumeBandsTest, EmptyOrderBook) {
    AggregatedOrderBook empty_book("BTCUSDT");
    
    auto result = empty_book.calculateVolumeBand(1000000.0);
    
    EXPECT_DOUBLE_EQ(result.bid_volume, 0.0);
    EXPECT_DOUBLE_EQ(result.ask_volume, 0.0);
}

TEST_F(VolumeBandsTest, WeightedAveragePriceCorrectness) {
    // Simple case: 2 levels with known prices
    AggregatedOrderBook simple_book("BTCUSDT");
    simple_book.updateExchangeOrderBook("Test",
        {{100.0, 1.0, "Test"}, {90.0, 1.0, "Test"}},  // 100 + 90 = 190 notional
        {{110.0, 1.0, "Test"}});
    
    auto result = simple_book.calculateVolumeBand(150.0);  // Takes 1.0 @ 100 + 0.5 @ 90
    
    // Weighted avg: (100*1.0 + 90*0.5555...) / 1.5555... ≈ 96.43
    EXPECT_NEAR(result.bid_price, 96.43, 0.5);
    EXPECT_NEAR(result.bid_volume, 1.56, 0.01);
}

// Parameterized test for standard notional values
class StandardNotionalTest : public VolumeBandsTest,
                             public ::testing::WithParamInterface<double> {};

TEST_P(StandardNotionalTest, CalculateForStandardNotionals) {
    double notional = GetParam();
    auto result = book->calculateVolumeBand(notional);
    
    EXPECT_GT(result.bid_volume, 0.0);
    EXPECT_GT(result.ask_volume, 0.0);
    EXPECT_GT(result.bid_price, 0.0);
    EXPECT_GT(result.ask_price, 0.0);
    EXPECT_DOUBLE_EQ(result.notional_value, notional);
}

INSTANTIATE_TEST_SUITE_P(StandardNotionals, StandardNotionalTest,
    ::testing::Values(1000000.0, 5000000.0, 10000000.0, 25000000.0, 50000000.0));

// Multi-exchange volume aggregation
TEST_F(VolumeBandsTest, MultiExchangeLiquidity) {
    // Add Coinbase with additional liquidity
    book->updateExchangeOrderBook("Coinbase",
        {{95005.0, 5.0, "Coinbase"}},  // 475k additional notional
        {{95015.0, 5.0, "Coinbase"}});
    
    auto result = book->calculateVolumeBand(500000.0);
    
    // Now has more liquidity from 2 exchanges
    // Should reach target more easily
    EXPECT_GT(result.bid_volume, 5.0);
}

