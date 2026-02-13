#include "MockConnector.h"
#include "../common/Logger.h"
#include <thread>
#include <cmath>

namespace aggregator {

// Callback mode constructor (legacy)
MockConnector::MockConnector(const std::string& exchange_name,
                             double base_price,
                             double volatility)
    : ExchangeConnector(exchange_name),
      base_price_(base_price),
      volatility_(volatility),
      current_mid_price_(base_price),
      update_interval_ms_(100),
      book_depth_(10),
      spread_bps_(5.0),
      rng_(std::random_device{}()),
      price_dist_(0.0, volatility),
      quantity_dist_(0.1, 5.0) {
}

// SPSC mode constructor (high-performance)
MockConnector::MockConnector(const std::string& exchange_name,
                             SPSCQueueCluster* queue_cluster,
                             const std::string& symbol,
                             double base_price,
                             double volatility)
    : ExchangeConnector(exchange_name, queue_cluster, symbol, "mock://" + exchange_name, 50),
      base_price_(base_price),
      volatility_(volatility),
      current_mid_price_(base_price),
      update_interval_ms_(100),
      book_depth_(10),
      spread_bps_(5.0),
      rng_(std::random_device{}()),
      price_dist_(0.0, volatility),
      quantity_dist_(0.1, 5.0) {
}

MockConnector::~MockConnector() {
    stop();
}

void MockConnector::start() {
    should_stop_ = false;
    is_connected_ = true;
    worker_thread_ = std::make_unique<std::thread>(&MockConnector::run, this);
    LOG_INFO("{} mock connector started", exchange_name_);
}

void MockConnector::stop() {
    ExchangeConnector::stop();
    LOG_INFO("{} mock connector stopped", exchange_name_);
}

void MockConnector::run() {
    while (!should_stop_) {
        generateOrderBook();
        std::this_thread::sleep_for(std::chrono::milliseconds(update_interval_ms_));
    }
}

void MockConnector::generateOrderBook() {
    // Apply random walk to mid price
    double price_change = price_dist_(rng_);
    current_mid_price_ *= (1.0 + price_change);
    
    // Keep price from drifting too far from base
    if (std::abs(current_mid_price_ - base_price_) > base_price_ * 0.05) {
        current_mid_price_ = base_price_ + (current_mid_price_ - base_price_) * 0.9;
    }
    
    // Calculate spread
    double half_spread = current_mid_price_ * (spread_bps_ / 10000.0) / 2.0;
    double best_bid = current_mid_price_ - half_spread;
    double best_ask = current_mid_price_ + half_spread;
    
    // Generate bids (descending from best bid)
    std::vector<std::pair<double, double>> bids;
    for (int i = 0; i < book_depth_; ++i) {
        double price_offset = i * (best_bid * 0.0001); // 1 bps per level
        double price = best_bid - price_offset;
        double quantity = quantity_dist_(rng_) * (1.0 + i * 0.2); // Larger quantities deeper in book
        bids.emplace_back(price, quantity);
    }
    
    // Generate asks (ascending from best ask)
    std::vector<std::pair<double, double>> asks;
    for (int i = 0; i < book_depth_; ++i) {
        double price_offset = i * (best_ask * 0.0001); // 1 bps per level
        double price = best_ask + price_offset;
        double quantity = quantity_dist_(rng_) * (1.0 + i * 0.2); // Larger quantities deeper in book
        asks.emplace_back(price, quantity);
    }
    
    // Notify callback
    notifyOrderBookUpdate(bids, asks);
}

} // namespace aggregator
