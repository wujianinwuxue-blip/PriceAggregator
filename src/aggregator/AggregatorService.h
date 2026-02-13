// AggregatorService.h
// SPSC Queue Cluster-based Aggregator Service
// High-performance architecture using lock-free SPSC queues
//
// Architecture:
//   [Exchange Connectors] --> [SPSC Queues] --> [Aggregator Thread] --> [SPSC Queues] --> [gRPC Service]

#pragma once

#include "../common/SPSCQueueCluster.h"
#include "../common/ExchangeConnector.h"
#include "../common/OrderBook.h"
#include "../common/Config.h"
#include "OrderBookAggregatorThread.h"
#include "aggregator.grpc.pb.h"
#include <grpcpp/grpcpp.h>
#include <memory>
#include <vector>
#include <atomic>
#include <thread>
#include <string>

namespace aggregator {

// Configuration for SPSC-based aggregator service
struct SPSCAggregatorConfig {
    std::string symbol = "BTCUSDT";
    std::size_t queue_capacity = 2048;  // SPSC queue capacity (power of 2)
    bool use_mock_data = false;         // Use mock connectors for testing
    AggregatorConfig aggregator_config; // Aggregator thread configuration
    std::vector<ExchangeConfig> exchanges; // Exchange configurations
};

// SPSC-based Aggregator Service Implementation
class AggregatorServiceImpl final : public AggregatorService::Service {
public:
    explicit AggregatorServiceImpl(const SPSCAggregatorConfig& config = SPSCAggregatorConfig());
    ~AggregatorServiceImpl();
    
    // Start the service (create queues, start threads)
    void start();
    
    // Stop the service
    void stop();
    
    // gRPC service methods
    grpc::Status SubscribeOrderBook(
        grpc::ServerContext* context,
        const SubscriptionRequest* request,
        grpc::ServerWriter<OrderBookSnapshot>* writer) override;
    
    grpc::Status SubscribeBBO(
        grpc::ServerContext* context,
        const SubscriptionRequest* request,
        grpc::ServerWriter<BestBidOffer>* writer) override;
    
    grpc::Status SubscribeVolumeBands(
        grpc::ServerContext* context,
        const SubscriptionRequest* request,
        grpc::ServerWriter<VolumeBands>* writer) override;
    
    grpc::Status SubscribePriceBands(
        grpc::ServerContext* context,
        const SubscriptionRequest* request,
        grpc::ServerWriter<PriceBands>* writer) override;
    
    // Get queue cluster (for monitoring/debugging)
    SPSCQueueCluster& getQueueCluster() { return *queue_cluster_; }
    
private:
    // Helper: convert ConsolidatedOrderBook to protobuf OrderBookSnapshot
    void convertToOrderBookSnapshot(const ConsolidatedOrderBook& consolidated,
                                    OrderBookSnapshot& snapshot);
    
    // Helper: convert ConsolidatedOrderBook to protobuf BBO
    void convertToBBO(const ConsolidatedOrderBook& consolidated,
                     BestBidOffer& bbo);
    
    // Helper: create AggregatedOrderBook from ConsolidatedOrderBook for analytics
    std::unique_ptr<AggregatedOrderBook> createAggregatedOrderBookFromConsolidated(
        const ConsolidatedOrderBook& consolidated);
    
    // Subscriber queue management (for fanout to multiple clients)
    std::string createSubscriberQueue();
    void destroySubscriberQueue(const std::string& queue_name);
    
    // Configuration
    SPSCAggregatorConfig config_;
    
    // SPSC Queue Cluster (manages all queues)
    std::unique_ptr<SPSCQueueCluster> queue_cluster_;
    
    // Aggregator Thread (central data aggregation)
    std::unique_ptr<OrderBookAggregatorThread> aggregator_thread_;
    
    // Exchange Connectors (producers)
    std::vector<std::unique_ptr<ExchangeConnector>> connectors_;
    
    // Running state
    std::atomic<bool> running_;
    
    // Subscriber management (for per-subscriber queues)
    std::atomic<uint64_t> next_subscriber_id_;
    std::mutex subscriber_mutex_;  // Protects queue registration/cleanup
    
    // Consumer queue name for monitor thread
    static constexpr const char* MONITOR_CONSUMER_NAME = "monitor_consumer";
};

} // namespace aggregator
