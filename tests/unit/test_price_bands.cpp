// test_price_bands.cpp
// Unit tests for price band calculations
// Tests basis point calculations and volume accumulation at price levels

#include "../../src/common/OrderBook.h"
#include <gtest/gtest.h>

using namespace aggregator;

class PriceBandsTest : public ::testing::Test {
protected:
    void SetUp() override {
        book = std::make_unique<AggregatedOrderBook>("BTCUSDT");
        
        // Setup order book with known price levels
        // BBO: 95000 bid / 95010 ask
        std::vector<OBPriceLevel> bids = {
            {95000.0, 1.0, "Binance"},   // BBO
            {94950.0, 2.0, "Binance"},   // -50 bps (~0.05%)
            {94900.0, 3.0, "Binance"},   // -100 bps (~0.1%)
            {94800.0, 4.0, "Binance"},   // -200 bps (~0.2%)
            {94525.0, 5.0, "Binance"},   // -500 bps (~0.5%)
            {94050.0, 6.0, "Binance"},   // -1000 bps (~1%)
            {93000.0, 7.0, "Binance"},   // Deep level
        };
        std::vector<OBPriceLevel> asks = {
            {95010.0, 1.0, "Binance"},   // BBO
            {95058.0, 2.0, "Binance"},   // +50 bps
            {95105.0, 3.0, "Binance"},   // +100 bps
            {95200.0, 4.0, "Binance"},   // +200 bps
            {95485.0, 5.0, "Binance"},   // +500 bps
            {95960.0, 6.0, "Binance"},   // +1000 bps
            {96500.0, 7.0, "Binance"},   // Deep level
        };
        
        book->updateExchangeOrderBook("Binance", bids, asks);
    }
    
    std::unique_ptr<AggregatedOrderBook> book;
};

TEST_F(PriceBandsTest, BasisPoints50) {
    auto result = book->calculatePriceBand(50);
    
    EXPECT_EQ(result.basis_points, 50);
    
    // 50 bps = 0.5% = 95000 * (1 - 0.005) = 94525
    EXPECT_NEAR(result.bid_price, 94525.0, 1.0);
    
    // 95010 * (1 + 0.005) = 95485.05
    EXPECT_NEAR(result.ask_price, 95485.05, 1.0);
    
    // Volume: should include all levels >= 94525
    // Levels: 95000(1), 94950(2), 94900(3), 94800(4), 94525(5) = 15 BTC
    EXPECT_NEAR(result.bid_volume, 15.0, 0.1);
    
    // Ask side: <= 95485.05
    // Levels: 95010(1), 95058(2), 95105(3), 95200(4), 95485(5) = 15 BTC
    EXPECT_NEAR(result.ask_volume, 15.0, 0.1);
}

TEST_F(PriceBandsTest, BasisPoints100) {
    auto result = book->calculatePriceBand(100);
    
    // 100 bps = 1% = 95000 * 0.99 = 94050
    EXPECT_NEAR(result.bid_price, 94050.0, 1.0);
    
    // 95010 * 1.01 = 95960.1
    EXPECT_NEAR(result.ask_price, 95960.1, 1.0);
    
    // Should include levels >= 94050
    // Levels: 95000(1), 94950(2), 94900(3), 94800(4), 94525(5), 94050(6) = 21 BTC
    EXPECT_NEAR(result.bid_volume, 21.0, 0.1);
    
    // Should include levels <= 95960.1
    // Levels: 95010(1), 95058(2), 95105(3), 95200(4), 95485(5), 95960(6) = 21 BTC
    EXPECT_NEAR(result.ask_volume, 21.0, 0.1);
}

TEST_F(PriceBandsTest, BasisPoints1000) {
    auto result = book->calculatePriceBand(1000);
    
    // 1000 bps = 10% = 95000 * 0.9 = 85500
    EXPECT_NEAR(result.bid_price, 85500.0, 10.0);
    
    // 95010 * 1.1 = 104511
    EXPECT_NEAR(result.ask_price, 104511.0, 10.0);
    
    // Should include all available levels (all are > 85500)
    // Total: 1+2+3+4+5+6+7 = 28 BTC
    EXPECT_NEAR(result.bid_volume, 28.0, 0.1);
    EXPECT_NEAR(result.ask_volume, 28.0, 0.1);
}

TEST_F(PriceBandsTest, EmptyOrderBook) {
    AggregatedOrderBook empty_book("BTCUSDT");
    
    auto result = empty_book.calculatePriceBand(50);
    
    EXPECT_EQ(result.basis_points, 50);
    EXPECT_DOUBLE_EQ(result.bid_price, 0.0);
    EXPECT_DOUBLE_EQ(result.ask_price, 0.0);
    EXPECT_DOUBLE_EQ(result.bid_volume, 0.0);
    EXPECT_DOUBLE_EQ(result.ask_volume, 0.0);
}

TEST_F(PriceBandsTest, VeryTightSpread) {
    AggregatedOrderBook tight_book("BTCUSDT");
    tight_book.updateExchangeOrderBook("Test",
        {{95000.0, 10.0, "Test"}},  // Large volume at BBO
        {{95001.0, 10.0, "Test"}});  // Very tight spread
    
    auto result = tight_book.calculatePriceBand(50);  // 0.5%
    
    // 50 bps from 95000 = 94525, should include the bid
    EXPECT_DOUBLE_EQ(result.bid_volume, 10.0);
    
    // 50 bps from 95001 = 95476, should include the ask
    EXPECT_DOUBLE_EQ(result.ask_volume, 10.0);
}

TEST_F(PriceBandsTest, WideSpread) {
    AggregatedOrderBook wide_book("BTCUSDT");
    wide_book.updateExchangeOrderBook("Test",
        {{95000.0, 1.0, "Test"}},
        {{96000.0, 1.0, "Test"}});  // 1000 point spread
    
    auto result = wide_book.calculatePriceBand(100);  // 1%
    
    // 1% from 95000 = 94050
    EXPECT_NEAR(result.bid_price, 94050.0, 1.0);
    
    // 1% from 96000 = 96960
    EXPECT_NEAR(result.ask_price, 96960.0, 1.0);
}

TEST_F(PriceBandsTest, MultipleLevelsWithinBand) {
    AggregatedOrderBook test_book("BTCUSDT");
    
    // Create tight order book where multiple levels fall within 100 bps
    test_book.updateExchangeOrderBook("Test",
        {{95000.0, 1.0, "Test"},
         {94990.0, 2.0, "Test"},
         {94980.0, 3.0, "Test"}},
        {{95010.0, 1.0, "Test"},
         {95020.0, 2.0, "Test"},
         {95030.0, 3.0, "Test"}});
    
    auto result = test_book.calculatePriceBand(100);  // 1%
    
    // 1% from 95000 = 94050, should include all 3 bid levels
    EXPECT_DOUBLE_EQ(result.bid_volume, 6.0);  // 1+2+3
    
    // 1% from 95010 = 95960.1, should include all 3 ask levels
    EXPECT_DOUBLE_EQ(result.ask_volume, 6.0);
}

TEST_F(PriceBandsTest, NoLevelsWithinBand) {
    AggregatedOrderBook test_book("BTCUSDT");
    
    // Create wide order book
    test_book.updateExchangeOrderBook("Test",
        {{95000.0, 1.0, "Test"},
         {90000.0, 10.0, "Test"}},  // 5% away
        {{95010.0, 1.0, "Test"},
         {100000.0, 10.0, "Test"}});  // 5% away
    
    auto result = test_book.calculatePriceBand(50);  // 0.5%
    
    // Only BBO level should be included
    EXPECT_DOUBLE_EQ(result.bid_volume, 1.0);
    EXPECT_DOUBLE_EQ(result.ask_volume, 1.0);
}

// Parameterized test for standard basis points
class StandardBasisPointsTest : public PriceBandsTest,
                                public ::testing::WithParamInterface<int> {};

TEST_P(StandardBasisPointsTest, CalculateForStandardBasisPoints) {
    int bp = GetParam();
    auto result = book->calculatePriceBand(bp);
    
    EXPECT_EQ(result.basis_points, bp);
    EXPECT_GT(result.bid_price, 0.0);
    EXPECT_GT(result.ask_price, 0.0);
    EXPECT_GT(result.bid_volume, 0.0);
    EXPECT_GT(result.ask_volume, 0.0);
    
    // Ask price should be higher than bid price
    EXPECT_GT(result.ask_price, result.bid_price);
}

INSTANTIATE_TEST_SUITE_P(StandardBasisPoints, StandardBasisPointsTest,
    ::testing::Values(50, 100, 200, 500, 1000));

TEST_F(PriceBandsTest, MultiExchangeAggregation) {
    // Add second exchange with better prices
    book->updateExchangeOrderBook("Coinbase",
        {{95005.0, 5.0, "Coinbase"}},  // Better than Binance BBO
        {{95008.0, 5.0, "Coinbase"}});
    
    auto result = book->calculatePriceBand(100);
    
    // BBO is now 95005 (Coinbase), so 100 bps = 95005 * 0.99 = 94054.95
    // Binance levels >= 94054.95: 95000(1), 94950(2), 94900(3), 94800(4), 94525(5) = 15 BTC
    // Coinbase levels >= 94054.95: 95005(5) = 5 BTC
    // Total = 20 BTC
    EXPECT_GE(result.bid_volume, 19.0);  // Has both Binance and Coinbase
    EXPECT_LE(result.bid_volume, 22.0);
}

TEST_F(PriceBandsTest, BasisPointsSymmetry) {
    // Test that bid and ask sides have similar behavior
    auto result = book->calculatePriceBand(200);
    
    // With symmetric order book, volumes should be similar
    double volume_ratio = result.bid_volume / result.ask_volume;
    EXPECT_NEAR(volume_ratio, 1.0, 0.5);  // Within 50% of each other
}

