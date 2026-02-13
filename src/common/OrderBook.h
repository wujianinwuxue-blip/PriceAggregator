// OrderBook.h
// Business logic classes for order book management and analytics
// Single-threaded, non-thread-safe classes used within OrderBookAggregatorThread
//
// This file contains:
// - OrderBook: single exchange order book
// - AggregatedOrderBook: multi-exchange aggregated order book with analytics

#pragma once

#include "order_book_data.h"
#include <map>
#include <string>
#include <vector>
#include <cstdint>
#include <algorithm>

namespace aggregator {

// Single exchange's order book (non-thread-safe)
class OrderBook {
public:
    OrderBook() = default;
    ~OrderBook() = default;
    
    // No need for copy/move as it's used internally
    OrderBook(const OrderBook&) = delete;
    OrderBook& operator=(const OrderBook&) = delete;
    
    void updateBid(double price, double quantity);
    void updateAsk(double price, double quantity);
    
    void removeBid(double price);
    void removeAsk(double price);
    
    void clear();
    
    const std::map<double, double, std::greater<double>>& getBids() const { return bids_; }
    const std::map<double, double, std::less<double>>& getAsks() const { return asks_; }
    
private:
    // Bids: price descending (highest first)
    std::map<double, double, std::greater<double>> bids_;
    // Asks: price ascending (lowest first)
    std::map<double, double, std::less<double>> asks_;
};

// Aggregated order book from multiple exchanges (non-thread-safe)
class AggregatedOrderBook {
public:
    explicit AggregatedOrderBook(const std::string& symbol);
    ~AggregatedOrderBook() = default;
    
    // No need for thread safety
    AggregatedOrderBook(const AggregatedOrderBook&) = delete;
    AggregatedOrderBook& operator=(const AggregatedOrderBook&) = delete;
    
    // Update a single exchange's order book
    void updateExchangeOrderBook(
        const std::string& exchange,
        const std::vector<OBPriceLevel>& bids,
        const std::vector<OBPriceLevel>& asks);
    
    // Get consolidated bids/asks (top N levels)
    std::vector<OBPriceLevel> getConsolidatedBids(size_t depth) const;
    std::vector<OBPriceLevel> getConsolidatedAsks(size_t depth) const;
    
    // Get best bid/offer
    bool getBBO(double& bid_price, double& bid_qty, std::string& bid_exchange,
                double& ask_price, double& ask_qty, std::string& ask_exchange) const;
    
    // Get last update timestamp
    std::int64_t getTimestamp() const { return last_update_ts_; }
    
    const std::string& getSymbol() const { return symbol_; }
    
    // Analytics: Calculate volume band for target notional value
    VolumeBandData calculateVolumeBand(double target_notional) const;
    
    // Analytics: Calculate price band for given basis points from BBO
    PriceBandData calculatePriceBand(int basis_points) const;
    
private:
    std::string symbol_;
    
    // Per-exchange order books
    std::map<std::string, OrderBook> exchange_books_;
    
    // Last update timestamp
    std::int64_t last_update_ts_;
};

} // namespace aggregator
