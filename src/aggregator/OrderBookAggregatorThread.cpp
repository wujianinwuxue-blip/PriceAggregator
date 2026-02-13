// OrderBookAggregatorThread.cpp
// Implementation of central aggregation thread

#include "OrderBookAggregatorThread.h"
#include "../common/Logger.h"
#include <sstream>
#include <iomanip>

#ifdef __linux__
#include <pthread.h>
#include <sched.h>
#endif

namespace aggregator {

OrderBookAggregatorThread::OrderBookAggregatorThread(SPSCQueueCluster& queue_cluster,
                                                     const std::string& symbol,
                                                     const AggregatorConfig& config)
    : queue_cluster_(queue_cluster),
      symbol_(symbol),
      config_(config),
      aggregated_book_(std::make_unique<AggregatedOrderBook>(symbol)),
      running_(false) {
    
    stats_.last_update_time = std::chrono::steady_clock::now();
    stats_start_time_ = std::chrono::steady_clock::now();
}

OrderBookAggregatorThread::~OrderBookAggregatorThread() {
    stop();
}

void OrderBookAggregatorThread::start() {
    if (running_.load()) {
        LOG_ERROR("Aggregator thread already running");
        return;
    }
    
    running_.store(true);
    worker_thread_ = std::make_unique<std::thread>(&OrderBookAggregatorThread::aggregationLoop, this);
    
    // Bind to CPU core if enabled
    if (config_.enable_cpu_binding) {
        bindToCPU(config_.cpu_core);
    }
    
    LOG_INFO("OrderBookAggregator thread started for {}", symbol_);
}

void OrderBookAggregatorThread::stop() {
    if (!running_.load()) {
        return;
    }
    
    LOG_INFO("Stopping OrderBookAggregator thread for {}...", symbol_);
    running_.store(false);
    
    // Give the thread a moment to exit cleanly
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    
    if (worker_thread_ && worker_thread_->joinable()) {
        worker_thread_->join();
    }
    
    LOG_INFO("OrderBookAggregator thread stopped for {}", symbol_);
}

void OrderBookAggregatorThread::aggregationLoop() {
    auto last_stats_time = std::chrono::steady_clock::now();
    
    // Get list of exchange names once
    std::vector<std::string> exchange_names = queue_cluster_.getExchangeNames();
    size_t current_exchange_idx = 0;
    
    LOG_INFO("Aggregator loop started, monitoring {} exchanges", exchange_names.size());
    
    while (running_.load()) {
        bool processed_any = false;
        
        // Round-robin polling of all exchange queues
        for (const auto& exchange_name : exchange_names) {
            if (pollExchangeQueue(exchange_name)) {
                processed_any = true;
                
                // Update statistics
                {
                    std::lock_guard<std::mutex> lock(stats_mutex_);
                    stats_.total_updates_processed++;
                    stats_.exchange_updates_processed++;
                    stats_.last_update_time = std::chrono::steady_clock::now();
                }
                
                // Publish consolidated order book after processing exchange update
                publishConsolidatedOrderBook();
            }
        }
        
        // If no data was processed, yield CPU briefly
        if (!processed_any) {
            std::this_thread::sleep_for(std::chrono::microseconds(config_.poll_interval_us));
        }
        
        // Print statistics periodically
        if (config_.enable_statistics) {
            auto now = std::chrono::steady_clock::now();
            auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(now - last_stats_time).count();
            
            if (elapsed >= static_cast<int64_t>(config_.stats_interval_ms)) {
                printStatistics();
                last_stats_time = now;
                
                // Reset period statistics
                std::lock_guard<std::mutex> lock(stats_mutex_);
                stats_.exchange_updates_processed = 0;
                stats_.consolidations_published = 0;
            }
        }
    }
}

bool OrderBookAggregatorThread::pollExchangeQueue(const std::string& exchange_name) {
    OrderBookUpdate update;
    
    // Try to dequeue from this exchange's SPSC queue
    if (!queue_cluster_.dequeueFromExchange(exchange_name, update)) {
        return false; // Queue is empty
    }
    
    // Convert OrderBookUpdate to the format expected by AggregatedOrderBook
    std::vector<OBPriceLevel> bids;
    std::vector<OBPriceLevel> asks;
    
    bids.reserve(update.bids.size());
    for (const auto& order : update.bids) {
        bids.emplace_back(order.price, order.volume, order.exchange);
    }
    
    asks.reserve(update.asks.size());
    for (const auto& order : update.asks) {
        asks.emplace_back(order.price, order.volume, order.exchange);
    }
    
    // Update aggregated order book (single-threaded, no locks needed)
    aggregated_book_->updateExchangeOrderBook(update.exchange, bids, asks);
    
    return true;
}

void OrderBookAggregatorThread::publishConsolidatedOrderBook() {
    // Get consolidated data from aggregated order book
    auto bids = aggregated_book_->getConsolidatedBids(100);  // Top 20 levels
    auto asks = aggregated_book_->getConsolidatedAsks(100);
    
    // Get BBO info
    double bid_price, bid_qty, ask_price, ask_qty;
    std::string bid_exchange, ask_exchange;
    
    bool has_bbo = aggregated_book_->getBBO(bid_price, bid_qty, bid_exchange,
                                            ask_price, ask_qty, ask_exchange);
    
    // Create consolidated order book
    ConsolidatedOrderBook consolidated;
    consolidated.symbol = symbol_;
    consolidated.ts = aggregated_book_->getTimestamp();
    
    // Convert OBPriceLevelRW to Order
    consolidated.bids.reserve(bids.size());
    for (const auto& level : bids) {
        consolidated.bids.emplace_back(level.price, level.quantity, level.exchange, consolidated.ts);
    }
    
    consolidated.asks.reserve(asks.size());
    for (const auto& level : asks) {
        consolidated.asks.emplace_back(level.price, level.quantity, level.exchange, consolidated.ts);
    }
    
    // Fill BBO info
    if (has_bbo) {
        consolidated.best_bid_price = bid_price;
        consolidated.best_bid_quantity = bid_qty;
        consolidated.best_bid_exchange = bid_exchange;
        consolidated.best_ask_price = ask_price;
        consolidated.best_ask_quantity = ask_qty;
        consolidated.best_ask_exchange = ask_exchange;
        consolidated.spread = ask_price - bid_price;
    }
    
    // Push to all consumer queues
    std::vector<std::string> consumer_names = queue_cluster_.getConsumerNames();
    for (const auto& consumer_name : consumer_names) {
        // Make a copy for each consumer (except the last one, which gets moved)
        if (consumer_name == consumer_names.back()) {
            queue_cluster_.enqueueToConsumer(consumer_name, std::move(consolidated));
        } else {
            ConsolidatedOrderBook copy = consolidated;
            queue_cluster_.enqueueToConsumer(consumer_name, std::move(copy));
        }
    }
    
    // Update statistics
    {
        std::lock_guard<std::mutex> lock(stats_mutex_);
        stats_.total_consolidations_published++;
        stats_.consolidations_published++;
    }
}

void OrderBookAggregatorThread::bindToCPU(int cpu_core) {
#ifdef __linux__
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(cpu_core, &cpuset);
    
    int result = pthread_setaffinity_np(worker_thread_->native_handle(), 
                                       sizeof(cpu_set_t), &cpuset);
    
    if (result != 0) {
        LOG_ERROR("Failed to bind aggregator thread to CPU {}: {}", cpu_core, result);
    } else {
        LOG_INFO("Aggregator thread bound to CPU core {}", cpu_core);
    }
#else
    LOG_WARN("CPU binding not supported on this platform");
#endif
}

void OrderBookAggregatorThread::printStatistics() {
    // Don't print statistics if we're stopping
    if (!running_.load()) {
        return;
    }
    
    std::lock_guard<std::mutex> lock(stats_mutex_);
    
    auto now = std::chrono::steady_clock::now();
    auto total_elapsed = std::chrono::duration_cast<std::chrono::seconds>(
        now - stats_start_time_).count();
    
    if (total_elapsed == 0) {
        return;
    }
    
    double avg_processing_rate = static_cast<double>(stats_.total_updates_processed) / total_elapsed;
    double avg_publishing_rate = static_cast<double>(stats_.total_consolidations_published) / total_elapsed;
    
    LOG_INFO("=== Aggregator Statistics ===");
    LOG_INFO("Total Updates Processed: {}", stats_.total_updates_processed);
    LOG_INFO("Total Consolidations Published: {}", stats_.total_consolidations_published);
    LOG_INFO("Average Processing Rate: {:.2f} updates/sec", avg_processing_rate);
    LOG_INFO("Average Publishing Rate: {:.2f} consolidations/sec", avg_publishing_rate);
    
    // Print queue sizes
    LOG_INFO("Exchange Queue Sizes:");
    auto exchange_names = queue_cluster_.getExchangeNames();
    for (const auto& name : exchange_names) {
        LOG_INFO("  {}: {}", name, queue_cluster_.getExchangeQueueSize(name));
    }
    
    LOG_INFO("Consumer Queue Sizes:");
    auto consumer_names = queue_cluster_.getConsumerNames();
    for (const auto& name : consumer_names) {
        LOG_INFO("  {}: {}", name, queue_cluster_.getConsumerQueueSize(name));
    }
    LOG_INFO("============================");
}

OrderBookAggregatorThread::Statistics OrderBookAggregatorThread::getStatistics() const {
    std::lock_guard<std::mutex> lock(stats_mutex_);
    return stats_;
}

} // namespace aggregator
