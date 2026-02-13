// order_book_data.h
// Data Transfer Objects (DTOs) for market data processing
// Optimized for SPSC queue transfer with move semantics and zero-copy design
//
// This file contains all data structures used for inter-thread communication:
// - Order, OrderBookUpdate, ConsolidatedOrderBook (SPSC queue payloads)
// - VolumeBandData, PriceBandData (analytics results)
// - OBPriceLevel (internal price level representation)

#pragma once
#include <cstdint>
#include <string>
#include <vector>

namespace aggregator {

// ============================================================================
// SPSC Queue Data Structures (used for inter-thread communication)
// ============================================================================

// Order: represents a single order in the order book
struct Order {
    double price;           // Price level
    double volume;          // Volume at this price level
    std::string exchange;   // Exchange name (for consolidated order books)
    std::int64_t ts;        // Timestamp in milliseconds

    // Constructors
    Order() : price(0.0), volume(0.0), exchange(""), ts(0) {}
    Order(double p, double v, const std::string& ex, std::int64_t t) 
        : price(p), volume(v), exchange(ex), ts(t) {}
    Order(double p, double v, std::int64_t t) : price(p), volume(v), exchange(""), ts(t) {}

    // Enable move and copy semantics
    Order(Order&&) noexcept = default;
    Order& operator=(Order&&) noexcept = default;
    Order(const Order&) = default;
    Order& operator=(const Order&) = default;
};

// OrderBookUpdate: incremental order book update from an exchange
// Used in SPSC queues for exchange → aggregator communication
struct OrderBookUpdate {
    std::string exchange;      // Exchange name (binance/coinbase/kraken)
    std::string symbol;        // Trading pair (BTCUSDT)
    std::vector<Order> bids;   // Bid side updates (buy orders)
    std::vector<Order> asks;   // Ask side updates (sell orders)
    std::int64_t ts;           // Update timestamp in milliseconds

    // Constructors
    OrderBookUpdate() : exchange(""), symbol(""), bids(), asks(), ts(0) {}
    OrderBookUpdate(std::string e, std::string s, std::vector<Order>&& b, std::vector<Order>&& a, std::int64_t t)
        : exchange(std::move(e)), symbol(std::move(s)), bids(std::move(b)), asks(std::move(a)), ts(t) {}

    // Enable move and copy semantics
    OrderBookUpdate(OrderBookUpdate&&) noexcept = default;
    OrderBookUpdate& operator=(OrderBookUpdate&&) noexcept = default;
    OrderBookUpdate(const OrderBookUpdate&) = default;
    OrderBookUpdate& operator=(const OrderBookUpdate&) = default;
};

// ConsolidatedOrderBook: aggregated order book from multiple exchanges
// Used in SPSC queues for aggregator → consumer communication
struct ConsolidatedOrderBook {
    std::string symbol;              // Trading pair (BTCUSDT)
    std::vector<Order> bids;         // Aggregated bid side (sorted by price descending)
    std::vector<Order> asks;         // Aggregated ask side (sorted by price ascending)
    std::int64_t ts;                 // Aggregation timestamp in milliseconds
    
    // Best bid/offer info
    double best_bid_price;
    double best_bid_quantity;
    std::string best_bid_exchange;
    double best_ask_price;
    double best_ask_quantity;
    std::string best_ask_exchange;
    double spread;

    // Constructors
    ConsolidatedOrderBook() 
        : symbol(""), bids(), asks(), ts(0),
          best_bid_price(0.0), best_bid_quantity(0.0), best_bid_exchange(""),
          best_ask_price(0.0), best_ask_quantity(0.0), best_ask_exchange(""),
          spread(0.0) {}
    ConsolidatedOrderBook(std::string s, std::vector<Order>&& b, std::vector<Order>&& a, std::int64_t t)
        : symbol(std::move(s)), bids(std::move(b)), asks(std::move(a)), ts(t),
          best_bid_price(0.0), best_bid_quantity(0.0), best_bid_exchange(""),
          best_ask_price(0.0), best_ask_quantity(0.0), best_ask_exchange(""),
          spread(0.0) {}

    // Enable move and copy semantics
    ConsolidatedOrderBook(ConsolidatedOrderBook&&) noexcept = default;
    ConsolidatedOrderBook& operator=(ConsolidatedOrderBook&&) noexcept = default;
    ConsolidatedOrderBook(const ConsolidatedOrderBook&) = default;
    ConsolidatedOrderBook& operator=(const ConsolidatedOrderBook&) = default;
};

// ============================================================================
// Analytics Data Structures (results from calculations)
// ============================================================================

// Volume band result: weighted average price for target notional value
struct VolumeBandData {
    double notional_value = 0.0;  // Target notional value in USD
    double bid_price = 0.0;       // Bid price to reach this notional
    double bid_volume = 0.0;      // Cumulative bid volume
    double ask_price = 0.0;       // Ask price to reach this notional
    double ask_volume = 0.0;      // Cumulative ask volume
};

// Price band result: volume available at basis points from BBO
struct PriceBandData {
    int basis_points = 0;         // Basis points from BBO (50/100/200/500/1000)
    double bid_price = 0.0;       // Bid price at this band
    double bid_volume = 0.0;      // Cumulative bid volume to this price
    double ask_price = 0.0;       // Ask price at this band
    double ask_volume = 0.0;      // Cumulative ask volume to this price
};

// ============================================================================
// Internal Data Structures
// ============================================================================

// OBPriceLevel: internal representation of a price level
// Used by OrderBook and AggregatedOrderBook classes
struct OBPriceLevel {
    double price;
    double quantity;
    std::string exchange;
    
    OBPriceLevel() : price(0.0), quantity(0.0), exchange("") {}
    OBPriceLevel(double p, double q, const std::string& ex)
        : price(p), quantity(q), exchange(ex) {}
};

} // namespace aggregator
