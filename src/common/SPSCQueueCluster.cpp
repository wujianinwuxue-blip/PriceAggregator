// SPSCQueueCluster.cpp
// Implementation of SPSC queue cluster manager

#include "SPSCQueueCluster.h"
#include <algorithm>
#include <mutex>
#include <shared_mutex>

namespace aggregator {

SPSCQueueCluster::SPSCQueueCluster(std::size_t queue_capacity)
    : queue_capacity_(queue_capacity) {
    // Queue capacity will be rounded up to next power of 2 by SPSCQueue constructor
}

// ===== Exchange Input Queues =====

bool SPSCQueueCluster::createExchangeQueue(const std::string& exchange_name) {
    std::unique_lock<std::shared_mutex> lock(map_mutex_);  // Exclusive lock for write
    
    // Check if queue already exists
    if (exchange_queues_.find(exchange_name) != exchange_queues_.end()) {
        return false; // Already exists
    }
    
    // Create new SPSC queue for this exchange
    exchange_queues_[exchange_name] = std::make_unique<SPSCQueue<OrderBookUpdate>>(queue_capacity_);
    return true;
}

bool SPSCQueueCluster::removeExchangeQueue(const std::string& exchange_name) {
    std::unique_lock<std::shared_mutex> lock(map_mutex_);  // Exclusive lock for write
    
    // Find the queue
    auto it = exchange_queues_.find(exchange_name);
    if (it == exchange_queues_.end()) {
        return false; // Queue not found
    }
    
    // Remove the queue (RAII will clean up the SPSC queue)
    exchange_queues_.erase(it);
    return true;
}

bool SPSCQueueCluster::enqueueFromExchange(const std::string& exchange_name, OrderBookUpdate&& update) {
    std::shared_lock<std::shared_mutex> lock(map_mutex_);  // Shared lock for read
    
    auto it = exchange_queues_.find(exchange_name);
    if (it == exchange_queues_.end()) {
        return false; // Queue not found
    }
    
    return it->second->enqueue(std::move(update));
}

bool SPSCQueueCluster::dequeueFromExchange(const std::string& exchange_name, OrderBookUpdate& update) {
    std::shared_lock<std::shared_mutex> lock(map_mutex_);  // Shared lock for read
    
    auto it = exchange_queues_.find(exchange_name);
    if (it == exchange_queues_.end()) {
        return false; // Queue not found
    }
    
    return it->second->dequeue(update);
}

std::vector<std::string> SPSCQueueCluster::getExchangeNames() const {
    std::shared_lock<std::shared_mutex> lock(map_mutex_);  // Shared lock for read
    
    std::vector<std::string> names;
    names.reserve(exchange_queues_.size());
    
    for (const auto& pair : exchange_queues_) {
        names.push_back(pair.first);
    }
    
    return names;
}

bool SPSCQueueCluster::isExchangeQueueEmpty(const std::string& exchange_name) const {
    std::shared_lock<std::shared_mutex> lock(map_mutex_);  // Shared lock for read
    
    auto it = exchange_queues_.find(exchange_name);
    if (it == exchange_queues_.end()) {
        return true; // Queue not found, consider it empty
    }
    
    return it->second->empty();
}

std::size_t SPSCQueueCluster::getExchangeQueueSize(const std::string& exchange_name) const {
    std::shared_lock<std::shared_mutex> lock(map_mutex_);  // Shared lock for read
    
    auto it = exchange_queues_.find(exchange_name);
    if (it == exchange_queues_.end()) {
        return 0; // Queue not found
    }
    
    return it->second->size();
}

// ===== Consolidated Output Queues =====

bool SPSCQueueCluster::createConsumerQueue(const std::string& consumer_name) {
    std::unique_lock<std::shared_mutex> lock(map_mutex_);  // Exclusive lock for write
    
    // Check if queue already exists
    if (consumer_queues_.find(consumer_name) != consumer_queues_.end()) {
        return false; // Already exists
    }
    
    // Create new SPSC queue for this consumer
    consumer_queues_[consumer_name] = std::make_unique<SPSCQueue<ConsolidatedOrderBook>>(queue_capacity_);
    return true;
}

bool SPSCQueueCluster::removeConsumerQueue(const std::string& consumer_name) {
    std::unique_lock<std::shared_mutex> lock(map_mutex_);  // Exclusive lock for write
    
    // Find the queue
    auto it = consumer_queues_.find(consumer_name);
    if (it == consumer_queues_.end()) {
        return false; // Queue not found
    }
    
    // Remove the queue (RAII will clean up the SPSC queue)
    consumer_queues_.erase(it);
    return true;
}

bool SPSCQueueCluster::enqueueToConsumer(const std::string& consumer_name, ConsolidatedOrderBook&& consolidated) {
    std::shared_lock<std::shared_mutex> lock(map_mutex_);  // Shared lock for read
    
    auto it = consumer_queues_.find(consumer_name);
    if (it == consumer_queues_.end()) {
        return false; // Queue not found
    }
    
    return it->second->enqueue(std::move(consolidated));
}

bool SPSCQueueCluster::dequeueFromConsumer(const std::string& consumer_name, ConsolidatedOrderBook& consolidated) {
    std::shared_lock<std::shared_mutex> lock(map_mutex_);  // Shared lock for read
    
    auto it = consumer_queues_.find(consumer_name);
    if (it == consumer_queues_.end()) {
        return false; // Queue not found
    }
    
    return it->second->dequeue(consolidated);
}

std::vector<std::string> SPSCQueueCluster::getConsumerNames() const {
    std::shared_lock<std::shared_mutex> lock(map_mutex_);  // Shared lock for read
    
    std::vector<std::string> names;
    names.reserve(consumer_queues_.size());
    
    for (const auto& pair : consumer_queues_) {
        names.push_back(pair.first);
    }
    
    return names;
}

bool SPSCQueueCluster::isConsumerQueueEmpty(const std::string& consumer_name) const {
    std::shared_lock<std::shared_mutex> lock(map_mutex_);  // Shared lock for read
    
    auto it = consumer_queues_.find(consumer_name);
    if (it == consumer_queues_.end()) {
        return true; // Queue not found, consider it empty
    }
    
    return it->second->empty();
}

std::size_t SPSCQueueCluster::getConsumerQueueSize(const std::string& consumer_name) const {
    std::shared_lock<std::shared_mutex> lock(map_mutex_);  // Shared lock for read
    
    auto it = consumer_queues_.find(consumer_name);
    if (it == consumer_queues_.end()) {
        return 0; // Queue not found
    }
    
    return it->second->size();
}

} // namespace aggregator
