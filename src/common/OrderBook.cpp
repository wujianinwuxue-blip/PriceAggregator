// OrderBook.cpp
// Simple non-thread-safe order book implementation

#include "OrderBook.h"
#include <chrono>
#include <algorithm>

namespace aggregator {

// ==================== OrderBook Implementation ====================

void OrderBook::updateBid(double price, double quantity) {
    if (quantity > 0.0) {
        bids_[price] = quantity;
    } else {
        bids_.erase(price);
    }
}

void OrderBook::updateAsk(double price, double quantity) {
    if (quantity > 0.0) {
        asks_[price] = quantity;
    } else {
        asks_.erase(price);
    }
}

void OrderBook::removeBid(double price) {
    bids_.erase(price);
}

void OrderBook::removeAsk(double price) {
    asks_.erase(price);
}

void OrderBook::clear() {
    bids_.clear();
    asks_.clear();
}

// ==================== AggregatedOrderBook Implementation ====================

AggregatedOrderBook::AggregatedOrderBook(const std::string& symbol)
    : symbol_(symbol),
      last_update_ts_(0) {
}

void AggregatedOrderBook::updateExchangeOrderBook(
    const std::string& exchange,
    const std::vector<OBPriceLevel>& bids,
    const std::vector<OBPriceLevel>& asks) {
    
    // Get or create exchange order book
    auto& book = exchange_books_[exchange];
    
    // Clear old data
    book.clear();
    
    // Update bids
    for (const auto& level : bids) {
        book.updateBid(level.price, level.quantity);
    }
    
    // Update asks
    for (const auto& level : asks) {
        book.updateAsk(level.price, level.quantity);
    }
    
    // Update timestamp
    last_update_ts_ = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}

std::vector<OBPriceLevel> AggregatedOrderBook::getConsolidatedBids(size_t depth) const {
    // Collect all bids from all exchanges
    std::vector<OBPriceLevel> all_bids;
    
    for (const auto& [exchange, book] : exchange_books_) {
        for (const auto& [price, quantity] : book.getBids()) {
            all_bids.emplace_back(price, quantity, exchange);
        }
    }
    
    // Sort by price descending (highest first)
    std::sort(all_bids.begin(), all_bids.end(),
              [](const OBPriceLevel& a, const OBPriceLevel& b) {
                  return a.price > b.price;
              });
    
    // Return top N levels
    if (all_bids.size() > depth) {
        all_bids.resize(depth);
    }
    
    return all_bids;
}

std::vector<OBPriceLevel> AggregatedOrderBook::getConsolidatedAsks(size_t depth) const {
    // Collect all asks from all exchanges
    std::vector<OBPriceLevel> all_asks;
    
    for (const auto& [exchange, book] : exchange_books_) {
        for (const auto& [price, quantity] : book.getAsks()) {
            all_asks.emplace_back(price, quantity, exchange);
        }
    }
    
    // Sort by price ascending (lowest first)
    std::sort(all_asks.begin(), all_asks.end(),
              [](const OBPriceLevel& a, const OBPriceLevel& b) {
                  return a.price < b.price;
              });
    
    // Return top N levels
    if (all_asks.size() > depth) {
        all_asks.resize(depth);
    }
    
    return all_asks;
}

bool AggregatedOrderBook::getBBO(double& bid_price, double& bid_qty, std::string& bid_exchange,
                                  double& ask_price, double& ask_qty, std::string& ask_exchange) const {
    // Find best bid (highest price)
    bool has_bid = false;
    bid_price = 0.0;
    
    for (const auto& [exchange, book] : exchange_books_) {
        const auto& bids = book.getBids();
        if (!bids.empty()) {
            const auto& [price, quantity] = *bids.begin();
            if (!has_bid || price > bid_price) {
                bid_price = price;
                bid_qty = quantity;
                bid_exchange = exchange;
                has_bid = true;
            }
        }
    }
    
    // Find best ask (lowest price)
    bool has_ask = false;
    ask_price = 0.0;
    
    for (const auto& [exchange, book] : exchange_books_) {
        const auto& asks = book.getAsks();
        if (!asks.empty()) {
            const auto& [price, quantity] = *asks.begin();
            if (!has_ask || price < ask_price) {
                ask_price = price;
                ask_qty = quantity;
                ask_exchange = exchange;
                has_ask = true;
            }
        }
    }
    
    return has_bid && has_ask;
}

VolumeBandData AggregatedOrderBook::calculateVolumeBand(double target_notional) const {
    VolumeBandData result;
    result.notional_value = target_notional;
    
    // Get consolidated bids and asks
    auto bids = getConsolidatedBids(1000);  // Get more levels for accurate calculation
    auto asks = getConsolidatedAsks(1000);
    
    // Calculate bid side (selling): start from best bid and go down
    // We want to know: at what average price can we sell $target_notional worth?
    double bid_notional_sum = 0.0;
    double bid_volume_sum = 0.0;
    
    for (const auto& level : bids) {
        double order_notional = level.price * level.quantity;
        
        if (bid_notional_sum + order_notional >= target_notional) {
            // This order completes our target
            double remaining_notional = target_notional - bid_notional_sum;
            double remaining_volume = remaining_notional / level.price;
            bid_volume_sum += remaining_volume;
            bid_notional_sum = target_notional;
            result.bid_price = target_notional / bid_volume_sum;  // Volume-weighted average price
            result.bid_volume = bid_volume_sum;
            break;
        } else {
            // Take entire order
            bid_notional_sum += order_notional;
            bid_volume_sum += level.quantity;
        }
    }
    
    // If we didn't reach target, use what we have
    if (bid_notional_sum < target_notional && bid_volume_sum > 0) {
        result.bid_price = bid_notional_sum / bid_volume_sum;
        result.bid_volume = bid_volume_sum;
    }
    
    // Calculate ask side (buying): start from best ask and go up
    // We want to know: at what average price can we buy $target_notional worth?
    double ask_notional_sum = 0.0;
    double ask_volume_sum = 0.0;
    
    for (const auto& level : asks) {
        double order_notional = level.price * level.quantity;
        
        if (ask_notional_sum + order_notional >= target_notional) {
            // This order completes our target
            double remaining_notional = target_notional - ask_notional_sum;
            double remaining_volume = remaining_notional / level.price;
            ask_volume_sum += remaining_volume;
            ask_notional_sum = target_notional;
            result.ask_price = target_notional / ask_volume_sum;  // Volume-weighted average price
            result.ask_volume = ask_volume_sum;
            break;
        } else {
            // Take entire order
            ask_notional_sum += order_notional;
            ask_volume_sum += level.quantity;
        }
    }
    
    // If we didn't reach target, use what we have
    if (ask_notional_sum < target_notional && ask_volume_sum > 0) {
        result.ask_price = ask_notional_sum / ask_volume_sum;
        result.ask_volume = ask_volume_sum;
    }
    
    return result;
}

PriceBandData AggregatedOrderBook::calculatePriceBand(int basis_points) const {
    PriceBandData result;
    result.basis_points = basis_points;
    
    // Get BBO first
    double best_bid_price, best_bid_qty, best_ask_price, best_ask_qty;
    std::string bid_exchange, ask_exchange;
    
    if (!getBBO(best_bid_price, best_bid_qty, bid_exchange, 
                best_ask_price, best_ask_qty, ask_exchange)) {
        // No BBO available
        return result;
    }
    
    // Calculate price thresholds
    // Basis points = (price_diff / reference_price) * 10000
    // For bids: target_price = BBO_bid * (1 - basis_points / 10000)
    // For asks: target_price = BBO_ask * (1 + basis_points / 10000)
    double bp_factor = basis_points / 10000.0;
    result.bid_price = best_bid_price * (1.0 - bp_factor);
    result.ask_price = best_ask_price * (1.0 + bp_factor);
    
    // Get consolidated order book
    auto bids = getConsolidatedBids(100);
    auto asks = getConsolidatedAsks(100);
    
    // Calculate bid volume: sum all bids from BBO down to target price
    for (const auto& level : bids) {
        if (level.price >= result.bid_price) {
            result.bid_volume += level.quantity;
        } else {
            break;  // Bids are sorted descending
        }
    }
    
    // Calculate ask volume: sum all asks from BBO up to target price
    for (const auto& level : asks) {
        if (level.price <= result.ask_price) {
            result.ask_volume += level.quantity;
        } else {
            break;  // Asks are sorted ascending
        }
    }
    
    return result;
}

} // namespace aggregator
