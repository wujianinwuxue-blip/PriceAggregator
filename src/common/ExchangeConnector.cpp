#include "ExchangeConnector.h"
#include "SPSCQueueCluster.h"
#include "order_book_data.h"
#include "Logger.h"
#include <chrono>
#include <atomic>

namespace aggregator {

// Callback mode constructor (legacy)
ExchangeConnector::ExchangeConnector(const std::string& exchange_name)
    : exchange_name_(exchange_name),
      symbol_(""),
      is_connected_(false),
      should_stop_(false),
      use_spsc_mode_(false),
      queue_cluster_(nullptr) {}

// SPSC mode constructor (high-performance)
ExchangeConnector::ExchangeConnector(const std::string& exchange_name,
                                     SPSCQueueCluster* queue_cluster,
                                     const std::string& symbol,
                                     const std::string& url,
                                     int order_book_depth)
    : exchange_name_(exchange_name),
      symbol_(symbol),
      url_(url),
      order_book_depth_(order_book_depth),
      is_connected_(false),
      should_stop_(false),
      use_spsc_mode_(true),
      queue_cluster_(queue_cluster) {
    
    // Create SPSC queue for this exchange in the cluster
    if (queue_cluster_) {
        queue_cluster_->createExchangeQueue(exchange_name_);
    }
}

ExchangeConnector::~ExchangeConnector() {
    stop();
}

void ExchangeConnector::stop() {
    should_stop_ = true;
    is_connected_ = false;
    
    if (worker_thread_ && worker_thread_->joinable()) {
        worker_thread_->join();
    }
}

void ExchangeConnector::setOrderBookCallback(OrderBookCallback callback) {
    order_book_callback_ = std::move(callback);
}

void ExchangeConnector::notifyOrderBookUpdate(
    const std::vector<std::pair<double, double>>& bids,
    const std::vector<std::pair<double, double>>& asks) {
    
    // SPSC mode: write to SPSC queue
    if (use_spsc_mode_ && queue_cluster_) {
        // Convert to OrderBookUpdate format
        std::vector<Order> bid_orders;
        std::vector<Order> ask_orders;
        
        auto now = std::chrono::system_clock::now();
        auto timestamp = std::chrono::duration_cast<std::chrono::milliseconds>(
            now.time_since_epoch()).count();
        
        bid_orders.reserve(bids.size());
        for (const auto& bid : bids) {
            bid_orders.emplace_back(bid.first, bid.second, timestamp);
        }
        
        ask_orders.reserve(asks.size());
        for (const auto& ask : asks) {
            ask_orders.emplace_back(ask.first, ask.second, timestamp);
        }
        
        // Emplace into SPSC queue (zero-copy)
        bool success = queue_cluster_->emplaceFromExchange(
            exchange_name_,
            exchange_name_,
            symbol_,
            std::move(bid_orders),
            std::move(ask_orders),
            timestamp
        );
        
        if (!success) {
            // Queue is full, data will be dropped
            // Use atomic to avoid data race across exchange connector threads
            static std::atomic<uint64_t> drop_count{0};
            uint64_t count = drop_count.fetch_add(1, std::memory_order_relaxed);
            if (count % 100 == 0) {
                LOG_WARN("{} SPSC queue full, dropped {} updates", exchange_name_, count);
            }
        }
    }
    // Callback mode (legacy): invoke callback function
    else if (order_book_callback_) {
        order_book_callback_(exchange_name_, bids, asks);
    }
}

} // namespace aggregator
