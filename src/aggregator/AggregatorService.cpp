// AggregatorService.cpp
// Implementation of SPSC-based Aggregator Service

#include "AggregatorService.h"
#include "BinanceConnector.h"
#include "CoinbaseConnector.h"
#include "KrakenConnector.h"
#include "MockConnector.h"
#include "../common/Logger.h"
#include <iostream>
#include <chrono>
#include <thread>

namespace aggregator {

AggregatorServiceImpl::AggregatorServiceImpl(const SPSCAggregatorConfig& config)
    : config_(config),
      running_(false),
      next_subscriber_id_(0) {
}

AggregatorServiceImpl::~AggregatorServiceImpl() {
    stop();
}

void AggregatorServiceImpl::start() {
    if (running_.load()) {
        LOG_ERROR("Aggregator service already running");
        return;
    }
    
    LOG_INFO("Starting SPSC Aggregator Service with queue cluster...");
    LOG_INFO("  Symbol: {}", config_.symbol);
    LOG_INFO("  Queue Capacity: {}", config_.queue_capacity);
    LOG_INFO("  Mock Mode: {}", config_.use_mock_data ? "enabled" : "disabled");
    
    // 1. Create SPSC Queue Cluster
    queue_cluster_ = std::make_unique<SPSCQueueCluster>(config_.queue_capacity);
    LOG_INFO("SPSC Queue Cluster created");
    
    // 2. Create consumer queue for monitor thread
    // Note: gRPC subscriber queues are created on-demand per client connection
    queue_cluster_->createConsumerQueue(MONITOR_CONSUMER_NAME);
    LOG_INFO("Created monitor consumer queue: {}", MONITOR_CONSUMER_NAME);
    
    // 3. Create and start exchange connectors (producers)
    if (config_.exchanges.empty()) {
        // No exchange config provided, use defaults
        if (config_.use_mock_data) {
            // Mock mode: create mock connectors for testing
            auto binance_mock = std::make_unique<MockConnector>(
                "Binance", queue_cluster_.get(), config_.symbol, 95000.0, 0.001);
            binance_mock->setUpdateInterval(100);
            connectors_.push_back(std::move(binance_mock));
            
            auto coinbase_mock = std::make_unique<MockConnector>(
                "Coinbase", queue_cluster_.get(), config_.symbol, 95010.0, 0.001);
            coinbase_mock->setUpdateInterval(150);
            connectors_.push_back(std::move(coinbase_mock));
            
            auto kraken_mock = std::make_unique<MockConnector>(
                "Kraken", queue_cluster_.get(), config_.symbol, 94990.0, 0.001);
            kraken_mock->setUpdateInterval(120);
            connectors_.push_back(std::move(kraken_mock));
            
            LOG_INFO("Created 3 default mock connectors (Binance, Coinbase, Kraken)");
        } else {
            // Production mode: create real exchange connectors with default settings
            connectors_.push_back(std::make_unique<BinanceConnector>(
                "Binance", config_.symbol, *queue_cluster_,
                "wss://stream.binance.com/ws/btcusdt@depth20@100ms", 100));
            connectors_.push_back(std::make_unique<CoinbaseConnector>(
                "Coinbase", config_.symbol, *queue_cluster_,
                "wss://advanced-trade-ws.coinbase.com", 100));
            connectors_.push_back(std::make_unique<KrakenConnector>(
                "Kraken", config_.symbol, *queue_cluster_,
                "wss://ws.kraken.com", 100));
            
            LOG_INFO("Created 3 default exchange connectors (Binance, Coinbase, Kraken)");
        }
    } else {
        // Use exchange configurations from config
        LOG_INFO("Creating connectors from configuration...");
        for (const auto& ex_config : config_.exchanges) {
            if (!ex_config.enabled) {
                LOG_INFO("  Skipping disabled exchange: {}", ex_config.name);
                continue;
            }
            
            LOG_INFO("  Creating connector for: {}", ex_config.name);
            
            if (config_.use_mock_data) {
                // Create mock connector with configured parameters
                auto mock = std::make_unique<MockConnector>(
                    ex_config.name, queue_cluster_.get(), config_.symbol,
                    ex_config.base_price, ex_config.volatility);
                mock->setUpdateInterval(100);
                connectors_.push_back(std::move(mock));
            } else {
                // Create real exchange connector based on name with config parameters
                if (ex_config.name == "Binance") {
                    connectors_.push_back(std::make_unique<BinanceConnector>(
                        ex_config.name, config_.symbol, *queue_cluster_,
                        ex_config.url, ex_config.order_book_depth));
                } else if (ex_config.name == "Coinbase") {
                    connectors_.push_back(std::make_unique<CoinbaseConnector>(
                        ex_config.name, config_.symbol, *queue_cluster_,
                        ex_config.url, ex_config.order_book_depth));
                } else if (ex_config.name == "Kraken") {
                    connectors_.push_back(std::make_unique<KrakenConnector>(
                        ex_config.name, config_.symbol, *queue_cluster_,
                        ex_config.url, ex_config.order_book_depth));
                } else {
                    LOG_WARN("  Warning: Unknown exchange {}, skipping", ex_config.name);
                }
            }
        }
        
        LOG_INFO("Created {} exchange connectors", connectors_.size());
    }
    
    // Start all connectors
    for (auto& connector : connectors_) {
        connector->start();
    }
    LOG_INFO("All exchange connectors started");
    
    // 4. Create and start aggregator thread (central processing)
    aggregator_thread_ = std::make_unique<OrderBookAggregatorThread>(
        *queue_cluster_, config_.symbol, config_.aggregator_config);
    aggregator_thread_->start();
    LOG_INFO("Aggregator thread started");
    
    running_.store(true);
    LOG_INFO("SPSC Aggregator Service fully started and operational");
}

void AggregatorServiceImpl::stop() {
    if (!running_.load()) {
        return;
    }
    
    LOG_INFO("Stopping Aggregator Service...");
    running_.store(false);
    
    // Stop exchange connectors first
    for (auto& connector : connectors_) {
        connector->stop();
    }
    connectors_.clear();
    LOG_INFO("Exchange connectors stopped");
    
    // Stop aggregator thread
    if (aggregator_thread_) {
        aggregator_thread_->stop();
        aggregator_thread_.reset();
    }
    LOG_INFO("Aggregator thread stopped");
    
    // Clean up queue cluster
    queue_cluster_.reset();
    LOG_INFO("SPSC Queue Cluster destroyed");
    
    LOG_INFO("Aggregator Service stopped");
}

// Create a unique per-subscriber queue for fanout
std::string AggregatorServiceImpl::createSubscriberQueue() {
    std::lock_guard<std::mutex> lock(subscriber_mutex_);
    
    // Generate unique queue name
    uint64_t subscriber_id = next_subscriber_id_.fetch_add(1, std::memory_order_relaxed);
    std::string queue_name = "grpc_subscriber_" + std::to_string(subscriber_id);
    
    // Create SPSC queue for this subscriber
    if (!queue_cluster_->createConsumerQueue(queue_name)) {
        LOG_ERROR("Failed to create subscriber queue: {}", queue_name);
        return "";
    }
    
    LOG_DEBUG("Created subscriber queue: {}", queue_name);
    return queue_name;
}

// Destroy subscriber queue on disconnection
void AggregatorServiceImpl::destroySubscriberQueue(const std::string& queue_name) {
    std::lock_guard<std::mutex> lock(subscriber_mutex_);
    
    // Remove the queue from the cluster to prevent memory leaks
    if (queue_cluster_->removeConsumerQueue(queue_name)) {
        LOG_DEBUG("Subscriber queue removed: {}", queue_name);
    } else {
        LOG_WARN("Failed to remove subscriber queue (already removed?): {}", queue_name);
    }
}

grpc::Status AggregatorServiceImpl::SubscribeOrderBook(
    grpc::ServerContext* context,
    const SubscriptionRequest* request,
    grpc::ServerWriter<OrderBookSnapshot>* writer) {
    
    // Create dedicated queue for this subscriber (enables true fanout)
    std::string queue_name = createSubscriberQueue();
    if (queue_name.empty()) {
        LOG_ERROR("Failed to create subscriber queue for OrderBook");
        return grpc::Status(grpc::INTERNAL, "Failed to allocate subscriber queue");
    }
    
    LOG_INFO("Client subscribed to OrderBook for {} (queue: {})", request->symbol(), queue_name);
    
    ConsolidatedOrderBook consolidated;
    
    while (running_.load() && !context->IsCancelled()) {
        // Read from this subscriber's dedicated queue
        if (queue_cluster_->dequeueFromConsumer(queue_name, consolidated)) {
            // Convert to protobuf and send
            OrderBookSnapshot snapshot;
            convertToOrderBookSnapshot(consolidated, snapshot);
            
            if (!writer->Write(snapshot)) {
                LOG_INFO("Client disconnected from OrderBook subscription (queue: {})", queue_name);
                break;
            }
        } else {
            // Queue empty, sleep briefly
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
    }
    
    LOG_INFO("OrderBook subscription ended for {} (queue: {})", request->symbol(), queue_name);
    destroySubscriberQueue(queue_name);
    return grpc::Status::OK;
}

grpc::Status AggregatorServiceImpl::SubscribeBBO(
    grpc::ServerContext* context,
    const SubscriptionRequest* request,
    grpc::ServerWriter<BestBidOffer>* writer) {
    
    // Create dedicated queue for this subscriber (enables true fanout)
    std::string queue_name = createSubscriberQueue();
    if (queue_name.empty()) {
        LOG_ERROR("Failed to create subscriber queue for BBO");
        return grpc::Status(grpc::INTERNAL, "Failed to allocate subscriber queue");
    }
    
    LOG_INFO("Client subscribed to BBO for {} (queue: {})", request->symbol(), queue_name);
    
    ConsolidatedOrderBook consolidated;
    
    while (running_.load() && !context->IsCancelled()) {
        // Read from this subscriber's dedicated queue
        if (queue_cluster_->dequeueFromConsumer(queue_name, consolidated)) {
            // Convert to BBO protobuf and send
            BestBidOffer bbo;
            convertToBBO(consolidated, bbo);
            
            if (!writer->Write(bbo)) {
                LOG_INFO("Client disconnected from BBO subscription (queue: {})", queue_name);
                break;
            }
        } else {
            // Queue empty, sleep briefly
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
    }
    
    LOG_INFO("BBO subscription ended for {} (queue: {})", request->symbol(), queue_name);
    destroySubscriberQueue(queue_name);
    return grpc::Status::OK;
}

grpc::Status AggregatorServiceImpl::SubscribeVolumeBands(
    grpc::ServerContext* context,
    const SubscriptionRequest* request,
    grpc::ServerWriter<VolumeBands>* writer) {
    
    // Create dedicated queue for this subscriber (enables true fanout)
    std::string queue_name = createSubscriberQueue();
    if (queue_name.empty()) {
        LOG_ERROR("Failed to create subscriber queue for VolumeBands");
        return grpc::Status(grpc::INTERNAL, "Failed to allocate subscriber queue");
    }
    
    LOG_INFO("Client subscribed to VolumeBands for {} (queue: {})", request->symbol(), queue_name);
    
    // Volume bands configuration (target notional values in USD)
    std::vector<double> notional_values = {1000000, 5000000, 10000000, 25000000, 50000000};
    ConsolidatedOrderBook consolidated;
    
    while (running_.load() && !context->IsCancelled()) {
        // Read from this subscriber's dedicated queue
        if (queue_cluster_->dequeueFromConsumer(queue_name, consolidated)) {
            VolumeBands bands;
            bands.set_symbol(consolidated.symbol);
            bands.set_timestamp(consolidated.ts);
            
            // Calculate volume bands for each notional target using aggregated order book
            // Note: We need to create a temporary AggregatedOrderBook from ConsolidatedOrderBook
            // In a real system, you might want to pass the AggregatedOrderBook directly
            auto agg_book = createAggregatedOrderBookFromConsolidated(consolidated);
            
            for (double notional : notional_values) {
                auto band_data = agg_book->calculateVolumeBand(notional);
                
                auto* band = bands.add_bands();
                band->set_notional_value(band_data.notional_value);
                band->set_bid_price(band_data.bid_price);
                band->set_ask_price(band_data.ask_price);
                band->set_bid_volume(band_data.bid_volume);
                band->set_ask_volume(band_data.ask_volume);
            }
            
            if (!writer->Write(bands)) {
                LOG_INFO("Client disconnected from VolumeBands subscription (queue: {})", queue_name);
                break;
            }
        } else {
            // Queue empty, sleep briefly
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
    }
    
    LOG_INFO("VolumeBands subscription ended for {} (queue: {})", request->symbol(), queue_name);
    destroySubscriberQueue(queue_name);
    return grpc::Status::OK;
}

grpc::Status AggregatorServiceImpl::SubscribePriceBands(
    grpc::ServerContext* context,
    const SubscriptionRequest* request,
    grpc::ServerWriter<PriceBands>* writer) {
    
    // Create dedicated queue for this subscriber (enables true fanout)
    std::string queue_name = createSubscriberQueue();
    if (queue_name.empty()) {
        LOG_ERROR("Failed to create subscriber queue for PriceBands");
        return grpc::Status(grpc::INTERNAL, "Failed to allocate subscriber queue");
    }
    
    LOG_INFO("Client subscribed to PriceBands for {} (queue: {})", request->symbol(), queue_name);
    
    // Price bands configuration (basis points from BBO)
    std::vector<int> basis_points = {50, 100, 200, 500, 1000};
    ConsolidatedOrderBook consolidated;
    
    while (running_.load() && !context->IsCancelled()) {
        // Read from this subscriber's dedicated queue
        if (queue_cluster_->dequeueFromConsumer(queue_name, consolidated)) {
            PriceBands bands;
            bands.set_symbol(consolidated.symbol);
            bands.set_timestamp(consolidated.ts);
            bands.set_bbo_bid(consolidated.best_bid_price);
            bands.set_bbo_ask(consolidated.best_ask_price);
            
            // Calculate price bands for each basis point level using aggregated order book
            auto agg_book = createAggregatedOrderBookFromConsolidated(consolidated);
            
            for (int bp : basis_points) {
                auto band_data = agg_book->calculatePriceBand(bp);
                
                auto* band = bands.add_bands();
                band->set_basis_points(band_data.basis_points);
                band->set_bid_price(band_data.bid_price);
                band->set_ask_price(band_data.ask_price);
                band->set_bid_volume(band_data.bid_volume);
                band->set_ask_volume(band_data.ask_volume);
            }
            
            if (!writer->Write(bands)) {
                LOG_INFO("Client disconnected from PriceBands subscription (queue: {})", queue_name);
                break;
            }
        } else {
            // Queue empty, sleep briefly
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
    }
    
    LOG_INFO("PriceBands subscription ended for {} (queue: {})", request->symbol(), queue_name);
    destroySubscriberQueue(queue_name);
    return grpc::Status::OK;
}

void AggregatorServiceImpl::convertToOrderBookSnapshot(
    const ConsolidatedOrderBook& consolidated,
    OrderBookSnapshot& snapshot) {
    
    snapshot.set_symbol(consolidated.symbol);
    snapshot.set_timestamp(consolidated.ts);
    
    // Convert bids
    for (const auto& order : consolidated.bids) {
        auto* level = snapshot.add_bids();
        level->set_price(order.price);
        level->set_quantity(order.volume);
        level->set_exchange(order.exchange);
    }
    
    // Convert asks
    for (const auto& order : consolidated.asks) {
        auto* level = snapshot.add_asks();
        level->set_price(order.price);
        level->set_quantity(order.volume);
        level->set_exchange(order.exchange);
    }
}

void AggregatorServiceImpl::convertToBBO(
    const ConsolidatedOrderBook& consolidated,
    BestBidOffer& bbo) {
    
    bbo.set_symbol(consolidated.symbol);
    bbo.set_timestamp(consolidated.ts);
    bbo.set_best_bid_price(consolidated.best_bid_price);
    bbo.set_best_bid_quantity(consolidated.best_bid_quantity);
    bbo.set_best_bid_exchange(consolidated.best_bid_exchange);
    bbo.set_best_ask_price(consolidated.best_ask_price);
    bbo.set_best_ask_quantity(consolidated.best_ask_quantity);
    bbo.set_best_ask_exchange(consolidated.best_ask_exchange);
    bbo.set_spread(consolidated.spread);
}

std::unique_ptr<AggregatedOrderBook> AggregatorServiceImpl::createAggregatedOrderBookFromConsolidated(
    const ConsolidatedOrderBook& consolidated) {
    
    auto agg_book = std::make_unique<AggregatedOrderBook>(consolidated.symbol);
    
    // Group orders by exchange
    std::map<std::string, std::vector<OBPriceLevel>> exchange_bids;
    std::map<std::string, std::vector<OBPriceLevel>> exchange_asks;
    
    for (const auto& order : consolidated.bids) {
        exchange_bids[order.exchange].emplace_back(order.price, order.volume, order.exchange);
    }
    
    for (const auto& order : consolidated.asks) {
        exchange_asks[order.exchange].emplace_back(order.price, order.volume, order.exchange);
    }
    
    // Update aggregated order book with each exchange's data
    for (const auto& [exchange, bids] : exchange_bids) {
        const auto& asks = exchange_asks[exchange];
        agg_book->updateExchangeOrderBook(exchange, bids, asks);
    }
    
    return agg_book;
}

} // namespace aggregator
