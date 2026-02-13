// SPSCQueueCluster.h
// Manages a cluster of SPSC queues for multi-producer multi-consumer scenarios
// Each producer has its own SPSC queue, and each consumer has its own SPSC queue
// This architecture achieves maximum performance by maintaining SPSC constraints
//
// Architecture:
//   [Exchange1] --> [SPSC Queue1] --\
//   [Exchange2] --> [SPSC Queue2] ----> [Aggregator Thread] --> [Consolidated SPSC] --> [gRPC Thread]
//   [Exchange3] --> [SPSC Queue3] --/                        \-> [Monitor SPSC] --> [Monitor Thread]

#pragma once

#include "spsc_queue.h"
#include "order_book_data.h"
#include <memory>
#include <string>
#include <map>
#include <vector>
#include <atomic>
#include <shared_mutex>

namespace aggregator {

// SPSC Queue Cluster Manager
// Manages all SPSC queues in the system for high-performance data flow
class SPSCQueueCluster {
public:
    // Constructor: initialize queue cluster with specified capacity
    explicit SPSCQueueCluster(std::size_t queue_capacity = 2048);
    
    // Destructor
    ~SPSCQueueCluster() = default;
    
    // Disable copy and move
    SPSCQueueCluster(const SPSCQueueCluster&) = delete;
    SPSCQueueCluster& operator=(const SPSCQueueCluster&) = delete;
    SPSCQueueCluster(SPSCQueueCluster&&) = delete;
    SPSCQueueCluster& operator=(SPSCQueueCluster&&) = delete;
    
    // ===== Exchange Input Queues (Multiple Producers -> Single Aggregator) =====
    
    // Create an input queue for an exchange producer
    // Each exchange connector writes to its own dedicated SPSC queue
    bool createExchangeQueue(const std::string& exchange_name);
    
    // Remove an exchange queue (cleanup on connector shutdown)
    bool removeExchangeQueue(const std::string& exchange_name);
    
    // Producer: enqueue order book update from exchange
    // Called by exchange connector threads (producers)
    bool enqueueFromExchange(const std::string& exchange_name, OrderBookUpdate&& update);
    
    // Producer: emplace order book update from exchange
    template <typename... Args>
    bool emplaceFromExchange(const std::string& exchange_name, Args&&... args) {
        std::shared_lock<std::shared_mutex> lock(map_mutex_);  // Shared lock for read
        
        auto it = exchange_queues_.find(exchange_name);
        if (it == exchange_queues_.end()) {
            return false;
        }
        return it->second->emplace(std::forward<Args>(args)...);
    }
    
    // Consumer: dequeue from a specific exchange queue
    // Called by aggregator thread (single consumer for all exchange queues)
    bool dequeueFromExchange(const std::string& exchange_name, OrderBookUpdate& update);
    
    // Get all exchange queue names
    std::vector<std::string> getExchangeNames() const;
    
    // Check if exchange queue is empty
    bool isExchangeQueueEmpty(const std::string& exchange_name) const;
    
    // Get exchange queue size (approximate)
    std::size_t getExchangeQueueSize(const std::string& exchange_name) const;
    
    // ===== Consolidated Output Queues (Single Aggregator -> Multiple Consumers) =====
    
    // Create an output queue for a consumer (e.g., gRPC pusher, monitor)
    bool createConsumerQueue(const std::string& consumer_name);
    
    // Remove an output queue for a consumer (cleanup on disconnect)
    bool removeConsumerQueue(const std::string& consumer_name);
    
    // Producer: aggregator enqueues consolidated order book to consumer queues
    // Called by aggregator thread (single producer for each consumer queue)
    bool enqueueToConsumer(const std::string& consumer_name, ConsolidatedOrderBook&& consolidated);
    
    // Producer: aggregator emplaces consolidated order book
    template <typename... Args>
    bool emplaceToConsumer(const std::string& consumer_name, Args&&... args) {
        std::shared_lock<std::shared_mutex> lock(map_mutex_);  // Shared lock for read
        
        auto it = consumer_queues_.find(consumer_name);
        if (it == consumer_queues_.end()) {
            return false;
        }
        return it->second->emplace(std::forward<Args>(args)...);
    }
    
    // Consumer: dequeue consolidated order book
    // Called by consumer threads (gRPC thread, monitor thread, etc.)
    bool dequeueFromConsumer(const std::string& consumer_name, ConsolidatedOrderBook& consolidated);
    
    // Get all consumer queue names
    std::vector<std::string> getConsumerNames() const;
    
    // Check if consumer queue is empty
    bool isConsumerQueueEmpty(const std::string& consumer_name) const;
    
    // Get consumer queue size (approximate)
    std::size_t getConsumerQueueSize(const std::string& consumer_name) const;
    
    // ===== Statistics and Monitoring =====
    
    // Get total number of exchange queues
    std::size_t getExchangeQueueCount() const {
        std::shared_lock<std::shared_mutex> lock(map_mutex_);
        return exchange_queues_.size();
    }
    
    // Get total number of consumer queues
    std::size_t getConsumerQueueCount() const {
        std::shared_lock<std::shared_mutex> lock(map_mutex_);
        return consumer_queues_.size();
    }
    
    // Get queue capacity (immutable, no lock needed)
    std::size_t getQueueCapacity() const { return queue_capacity_; }
    
private:
    // Queue capacity (power of 2, e.g., 2048)
    std::size_t queue_capacity_;
    
    // Exchange input queues: exchange_name -> SPSC queue
    // Each exchange connector (producer) has its own queue
    std::map<std::string, std::unique_ptr<SPSCQueue<OrderBookUpdate>>> exchange_queues_;
    
    // Consumer output queues: consumer_name -> SPSC queue
    // Each consumer (gRPC thread, monitor thread) has its own queue
    std::map<std::string, std::unique_ptr<SPSCQueue<ConsolidatedOrderBook>>> consumer_queues_;
    
    // Reader-writer lock for thread-safe map access
    // - Shared (read) lock: concurrent map lookups (find operations)
    // - Exclusive (write) lock: map modifications (insert/erase)
    // Note: actual SPSC queue operations remain lock-free
    mutable std::shared_mutex map_mutex_;
};

} // namespace aggregator
