// OrderBookAggregatorThread.h
// Central aggregation thread that consumes from multiple exchange SPSC queues
// and produces consolidated order book to consumer SPSC queues
//
// Architecture Role:
//   - Single consumer of all exchange input queues (maintains SPSC property)
//   - Single producer to all consumer output queues (maintains SPSC property)
//   - Core aggregation logic: merge order books from multiple exchanges

#pragma once

#include "../common/SPSCQueueCluster.h"
#include "../common/OrderBook.h"
#include <memory>
#include <atomic>
#include <thread>
#include <chrono>
#include <vector>

namespace aggregator {

// Aggregator thread configuration
struct AggregatorConfig {
    std::size_t poll_interval_us = 100;  // Polling interval in microseconds
    bool enable_cpu_binding = false;     // Enable CPU core binding
    int cpu_core = 1;                    // CPU core to bind to (if enabled)
    bool enable_statistics = true;       // Enable statistics collection
    std::size_t stats_interval_ms = 5000; // Statistics output interval
};

// Central aggregator thread
// Responsibilities:
//   1. Poll all exchange input queues in round-robin fashion
//   2. Merge order book updates from different exchanges
//   3. Generate consolidated order book
//   4. Push consolidated order book to all consumer queues
class OrderBookAggregatorThread {
public:
    // Constructor
    OrderBookAggregatorThread(SPSCQueueCluster& queue_cluster,
                              const std::string& symbol,
                              const AggregatorConfig& config = AggregatorConfig());
    
    // Destructor
    ~OrderBookAggregatorThread();
    
    // Disable copy and move
    OrderBookAggregatorThread(const OrderBookAggregatorThread&) = delete;
    OrderBookAggregatorThread& operator=(const OrderBookAggregatorThread&) = delete;
    OrderBookAggregatorThread(OrderBookAggregatorThread&&) = delete;
    OrderBookAggregatorThread& operator=(OrderBookAggregatorThread&&) = delete;
    
    // Start aggregation thread
    void start();
    
    // Stop aggregation thread
    void stop();
    
    // Check if thread is running
    bool isRunning() const { return running_.load(); }
    
    // Get statistics
    struct Statistics {
        uint64_t total_updates_processed = 0;
        uint64_t total_consolidations_published = 0;
        uint64_t exchange_updates_processed = 0;  // Current period
        uint64_t consolidations_published = 0;     // Current period
        double processing_rate = 0.0;              // Updates per second
        double publishing_rate = 0.0;              // Consolidations per second
        std::chrono::steady_clock::time_point last_update_time;
    };
    
    Statistics getStatistics() const;
    
private:
    // Main aggregation loop
    void aggregationLoop();
    
    // Poll a single exchange queue and process updates
    bool pollExchangeQueue(const std::string& exchange_name);
    
    // Generate consolidated order book and push to consumers
    void publishConsolidatedOrderBook();
    
    // Bind thread to CPU core (for performance optimization)
    void bindToCPU(int cpu_core);
    
    // Print statistics
    void printStatistics();
    
    // Reference to queue cluster
    SPSCQueueCluster& queue_cluster_;
    
    // Symbol to aggregate (e.g., "BTCUSDT")
    std::string symbol_;
    
    // Configuration
    AggregatorConfig config_;
    
    // Aggregated order book (single-threaded, no locks needed)
    std::unique_ptr<AggregatedOrderBook> aggregated_book_;
    
    // Thread management
    std::atomic<bool> running_;
    std::unique_ptr<std::thread> worker_thread_;
    
    // Statistics
    mutable std::mutex stats_mutex_;
    Statistics stats_;
    std::chrono::steady_clock::time_point stats_start_time_;
};

} // namespace aggregator
