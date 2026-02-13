#pragma once

#include <string>
#include <functional>
#include <vector>
#include <memory>
#include <atomic>
#include <thread>

// Forward declaration
namespace aggregator {
    class SPSCQueueCluster;
}

namespace aggregator {

// Callback for order book updates (legacy mode)
using OrderBookCallback = std::function<void(
    const std::string& exchange,
    const std::vector<std::pair<double, double>>& bids,
    const std::vector<std::pair<double, double>>& asks
)>;

// Base class for exchange connectors
// Supports two modes:
//   1. Callback mode (legacy): uses callback function
//   2. SPSC mode (high-performance): writes directly to SPSC queue
class ExchangeConnector {
public:
    // Constructor with callback mode (legacy)
    explicit ExchangeConnector(const std::string& exchange_name);
    
    // Constructor with SPSC queue mode (high-performance)
    ExchangeConnector(const std::string& exchange_name, 
                     SPSCQueueCluster* queue_cluster,
                     const std::string& symbol,
                     const std::string& url,
                     int order_book_depth);
    
    virtual ~ExchangeConnector();
    
    // Start the connection and subscribe to market data
    virtual void start() = 0;
    
    // Stop the connection
    virtual void stop();
    
    // Set callback for order book updates (callback mode only)
    void setOrderBookCallback(OrderBookCallback callback);
    
    // Get exchange name
    std::string getExchangeName() const { return exchange_name_; }
    
    // Get symbol
    std::string getSymbol() const { return symbol_; }
    
    // Check if connected
    bool isConnected() const { return is_connected_.load(); }
    
    // Check if using SPSC mode
    bool isUsingSPSC() const { return use_spsc_mode_; }
    
    // Get order book depth limit
    int getOrderBookDepth() const { return order_book_depth_; }
    
protected:
    std::string exchange_name_;
    std::string symbol_;
    std::string url_;
    int order_book_depth_;
    OrderBookCallback order_book_callback_;
    std::atomic<bool> is_connected_;
    std::atomic<bool> should_stop_;
    std::unique_ptr<std::thread> worker_thread_;
    
    // SPSC mode
    bool use_spsc_mode_;
    SPSCQueueCluster* queue_cluster_;  // Not owned
    
    // Notify callback with order book update (works in both modes)
    // In SPSC mode, writes to SPSC queue
    // In callback mode, invokes callback function
    void notifyOrderBookUpdate(const std::vector<std::pair<double, double>>& bids,
                               const std::vector<std::pair<double, double>>& asks);
};

} // namespace aggregator
