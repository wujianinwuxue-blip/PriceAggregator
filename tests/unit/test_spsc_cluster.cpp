// test_spsc_cluster.cpp
// Unit tests for SPSCQueueCluster management
// Tests queue creation, routing, and multi-producer/consumer scenarios

#include "../../src/common/SPSCQueueCluster.h"
#include "../../src/common/order_book_data.h"
#include <gtest/gtest.h>
#include <thread>
#include <chrono>
#include <iomanip>
#include <random>

using namespace aggregator;

class SPSCQueueClusterTest : public ::testing::Test {
protected:
    void SetUp() override {
        cluster = std::make_unique<SPSCQueueCluster>(1024);
    }
    
    std::unique_ptr<SPSCQueueCluster> cluster;
};

// ============================================================================
// Queue Creation Tests
// ============================================================================

TEST_F(SPSCQueueClusterTest, CreateExchangeQueue) {
    EXPECT_TRUE(cluster->createExchangeQueue("Binance"));
    EXPECT_EQ(cluster->getExchangeQueueCount(), 1);
    
    auto names = cluster->getExchangeNames();
    EXPECT_EQ(names.size(), 1);
    EXPECT_EQ(names[0], "Binance");
}

TEST_F(SPSCQueueClusterTest, CreateMultipleExchangeQueues) {
    EXPECT_TRUE(cluster->createExchangeQueue("Binance"));
    EXPECT_TRUE(cluster->createExchangeQueue("Coinbase"));
    EXPECT_TRUE(cluster->createExchangeQueue("Kraken"));
    
    EXPECT_EQ(cluster->getExchangeQueueCount(), 3);
    
    auto names = cluster->getExchangeNames();
    EXPECT_EQ(names.size(), 3);
}

TEST_F(SPSCQueueClusterTest, CreateConsumerQueue) {
    EXPECT_TRUE(cluster->createConsumerQueue("grpc"));
    EXPECT_EQ(cluster->getConsumerQueueCount(), 1);
    
    auto names = cluster->getConsumerNames();
    EXPECT_EQ(names.size(), 1);
    EXPECT_EQ(names[0], "grpc");
}

TEST_F(SPSCQueueClusterTest, CreateMultipleConsumerQueues) {
    EXPECT_TRUE(cluster->createConsumerQueue("grpc"));
    EXPECT_TRUE(cluster->createConsumerQueue("monitor"));
    EXPECT_TRUE(cluster->createConsumerQueue("logger"));
    
    EXPECT_EQ(cluster->getConsumerQueueCount(), 3);
}

// ============================================================================
// Exchange Queue Operations
// ============================================================================

TEST_F(SPSCQueueClusterTest, EnqueueDequeueExchange) {
    cluster->createExchangeQueue("Binance");
    
    OrderBookUpdate update;
    update.exchange = "Binance";
    update.symbol = "BTCUSDT";
    update.ts = 12345;
    
    EXPECT_TRUE(cluster->enqueueFromExchange("Binance", std::move(update)));
    EXPECT_EQ(cluster->getExchangeQueueSize("Binance"), 1);
    
    OrderBookUpdate received;
    EXPECT_TRUE(cluster->dequeueFromExchange("Binance", received));
    EXPECT_EQ(received.exchange, "Binance");
    EXPECT_EQ(received.symbol, "BTCUSDT");
    EXPECT_EQ(received.ts, 12345);
}

TEST_F(SPSCQueueClusterTest, EnqueueToNonExistentExchange) {
    OrderBookUpdate update;
    update.exchange = "NonExistent";
    
    EXPECT_FALSE(cluster->enqueueFromExchange("NonExistent", std::move(update)));
}

TEST_F(SPSCQueueClusterTest, DequeueFromEmptyExchange) {
    cluster->createExchangeQueue("Binance");
    
    OrderBookUpdate update;
    EXPECT_FALSE(cluster->dequeueFromExchange("Binance", update));
}

TEST_F(SPSCQueueClusterTest, ExchangeQueueIsEmpty) {
    cluster->createExchangeQueue("Binance");
    
    EXPECT_TRUE(cluster->isExchangeQueueEmpty("Binance"));
    
    OrderBookUpdate update;
    update.exchange = "Binance";
    cluster->enqueueFromExchange("Binance", std::move(update));
    
    EXPECT_FALSE(cluster->isExchangeQueueEmpty("Binance"));
}

// ============================================================================
// Consumer Queue Operations
// ============================================================================

TEST_F(SPSCQueueClusterTest, EnqueueDequeueConsumer) {
    cluster->createConsumerQueue("grpc");
    
    ConsolidatedOrderBook consolidated;
    consolidated.symbol = "BTCUSDT";
    consolidated.ts = 67890;
    consolidated.best_bid_price = 95000.0;
    consolidated.best_ask_price = 95010.0;
    
    EXPECT_TRUE(cluster->enqueueToConsumer("grpc", std::move(consolidated)));
    EXPECT_EQ(cluster->getConsumerQueueSize("grpc"), 1);
    
    ConsolidatedOrderBook received;
    EXPECT_TRUE(cluster->dequeueFromConsumer("grpc", received));
    EXPECT_EQ(received.symbol, "BTCUSDT");
    EXPECT_EQ(received.ts, 67890);
    EXPECT_DOUBLE_EQ(received.best_bid_price, 95000.0);
}

TEST_F(SPSCQueueClusterTest, EnqueueToNonExistentConsumer) {
    ConsolidatedOrderBook consolidated;
    
    EXPECT_FALSE(cluster->enqueueToConsumer("NonExistent", std::move(consolidated)));
}

TEST_F(SPSCQueueClusterTest, ConsumerQueueIsEmpty) {
    cluster->createConsumerQueue("grpc");
    
    EXPECT_TRUE(cluster->isConsumerQueueEmpty("grpc"));
    
    ConsolidatedOrderBook consolidated;
    cluster->enqueueToConsumer("grpc", std::move(consolidated));
    
    EXPECT_FALSE(cluster->isConsumerQueueEmpty("grpc"));
}

// ============================================================================
// Multi-Producer Single-Consumer Pattern
// ============================================================================

TEST_F(SPSCQueueClusterTest, MultipleProducersRoundRobin) {
    // Create 3 exchange queues
    cluster->createExchangeQueue("Binance");
    cluster->createExchangeQueue("Coinbase");
    cluster->createExchangeQueue("Kraken");
    
    // Each producer sends 10 messages
    std::vector<std::thread> producers;
    std::atomic<int> total_sent{0};
    
    for (const auto& exchange : {"Binance", "Coinbase", "Kraken"}) {
        producers.emplace_back([&, exchange]() {
            for (int i = 0; i < 10; i++) {
                OrderBookUpdate update;
                update.exchange = exchange;
                update.symbol = "BTCUSDT";
                update.ts = i;
                
                while (!cluster->enqueueFromExchange(exchange, std::move(update))) {
                    std::this_thread::yield();
                }
                total_sent++;
            }
        });
    }
    
    // Single consumer polls all queues
    std::atomic<int> total_received{0};
    std::map<std::string, int> per_exchange_count;
    
    std::thread consumer([&]() {
        auto exchanges = cluster->getExchangeNames();
        while (total_received < 30) {
            for (const auto& exchange : exchanges) {
                OrderBookUpdate update;
                if (cluster->dequeueFromExchange(exchange, update)) {
                    per_exchange_count[update.exchange]++;
                    total_received++;
                }
            }
        }
    });
    
    for (auto& t : producers) t.join();
    consumer.join();
    
    EXPECT_EQ(total_sent, 30);
    EXPECT_EQ(total_received, 30);
    EXPECT_EQ(per_exchange_count["Binance"], 10);
    EXPECT_EQ(per_exchange_count["Coinbase"], 10);
    EXPECT_EQ(per_exchange_count["Kraken"], 10);
}

// ============================================================================
// Single-Producer Multi-Consumer Pattern
// ============================================================================

TEST_F(SPSCQueueClusterTest, SingleProducerMultipleConsumers) {
    // Create 3 consumer queues
    cluster->createConsumerQueue("grpc");
    cluster->createConsumerQueue("monitor");
    cluster->createConsumerQueue("logger");
    
    const int num_messages = 100;
    
    // Single producer (aggregator) sends to all consumers
    std::thread producer([&]() {
        auto consumers = cluster->getConsumerNames();
        for (int i = 0; i < num_messages; i++) {
            for (const auto& consumer : consumers) {
                ConsolidatedOrderBook consolidated;
                consolidated.symbol = "BTCUSDT";
                consolidated.ts = i;
                
                while (!cluster->enqueueToConsumer(consumer, std::move(consolidated))) {
                    std::this_thread::yield();
                }
            }
        }
    });
    
    // Multiple consumers
    std::vector<std::thread> consumers;
    std::atomic<int> grpc_count{0};
    std::atomic<int> monitor_count{0};
    std::atomic<int> logger_count{0};
    
    consumers.emplace_back([&]() {
        ConsolidatedOrderBook data;
        while (grpc_count < num_messages) {
            if (cluster->dequeueFromConsumer("grpc", data)) {
                grpc_count++;
            }
        }
    });
    
    consumers.emplace_back([&]() {
        ConsolidatedOrderBook data;
        while (monitor_count < num_messages) {
            if (cluster->dequeueFromConsumer("monitor", data)) {
                monitor_count++;
            }
        }
    });
    
    consumers.emplace_back([&]() {
        ConsolidatedOrderBook data;
        while (logger_count < num_messages) {
            if (cluster->dequeueFromConsumer("logger", data)) {
                logger_count++;
            }
        }
    });
    
    producer.join();
    for (auto& t : consumers) t.join();
    
    EXPECT_EQ(grpc_count, num_messages);
    EXPECT_EQ(monitor_count, num_messages);
    EXPECT_EQ(logger_count, num_messages);
}

// ============================================================================
// Stress Tests
// ============================================================================

// Medium stress test - validates realistic multi-producer pattern
TEST_F(SPSCQueueClusterTest, MediumLoadStress) {
    const size_t num_messages = 1000;
    
    // Realistic queue size for production
    auto test_cluster = std::make_unique<SPSCQueueCluster>(4096);
    for (const auto& ex : {"Binance", "Coinbase", "Kraken"}) {
        test_cluster->createExchangeQueue(ex);
    }
    test_cluster->createConsumerQueue("grpc");
    
    std::atomic<size_t> total_produced{0};
    std::atomic<size_t> total_consumed{0};
    std::atomic<bool> producers_done{false};
    
    auto start = std::chrono::high_resolution_clock::now();
    
    // 3 exchange producers (simulates real connectors)
    std::vector<std::thread> producers;
    size_t producer_id = 0;
    for (const auto& ex : {"Binance", "Coinbase", "Kraken"}) {
        size_t messages_for_this_producer = num_messages / 3;
        if (producer_id == 0) messages_for_this_producer += num_messages % 3;  // First gets remainder
        producer_id++;
        
        producers.emplace_back([&, ex, messages_for_this_producer]() {
            for (size_t i = 0; i < messages_for_this_producer; i++) {
                OrderBookUpdate update;
                update.exchange = ex;
                update.symbol = "BTCUSDT";
                update.ts = i;
                
                // Production-style retry with exponential backoff
                int backoff = 1;
                while (!test_cluster->enqueueFromExchange(ex, std::move(update))) {
                    for (int j = 0; j < backoff; j++) {
                        // Busy-spin: better for lock-free queues
                    }
                    backoff = std::min(backoff * 2, 1000);  // Exponential backoff, max 1000
                }
                total_produced++;
            }
        });
    }
    
    // Aggregator thread (processes updates from all exchanges)
    std::thread aggregator([&]() {
        auto exchanges = test_cluster->getExchangeNames();
        
        while (!producers_done || total_consumed < total_produced) {
            bool processed_any = false;
            
            // Round-robin through exchanges
            for (const auto& ex : exchanges) {
                OrderBookUpdate update;
                if (test_cluster->dequeueFromExchange(ex, update)) {
                    processed_any = true;
                    
                    // Create consolidated book
                    ConsolidatedOrderBook consolidated;
                    consolidated.symbol = update.symbol;
                    consolidated.ts = update.ts;
                    
                    // Enqueue to consumers (should rarely fail with proper sizing)
                    while (!test_cluster->enqueueToConsumer("grpc", std::move(consolidated))) {
                        // Brief spin
                        for (int i = 0; i < 10; i++) {}
                    }
                    total_consumed++;
                }
            }
            
            // Cooperative yielding when idle
            if (!processed_any) {
                std::this_thread::yield();
            }
        }
    });
    
    for (auto& t : producers) t.join();
    producers_done = true;
    aggregator.join();
    
    auto end = std::chrono::high_resolution_clock::now();
    auto duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end - start).count();
    
    EXPECT_EQ(total_consumed, total_produced);
    EXPECT_EQ(total_produced, num_messages);
    
    // Performance metrics
    double throughput = (num_messages * 1000000.0) / duration_us;
    std::cout << "Medium Load: " << num_messages << " messages in " 
              << duration_us << "μs (" << static_cast<int>(throughput) 
              << " msgs/sec)" << std::endl;
}

// Heavy stress test - disabled by default, for thorough validation
TEST_F(SPSCQueueClusterTest, HeavyLoadStress) {
    const size_t num_messages = 10000;  // 10k with realistic patterns
    
    // Large queues for high-throughput scenarios
    auto large_cluster = std::make_unique<SPSCQueueCluster>(16384);
    for (const auto& ex : {"Binance", "Coinbase", "Kraken"}) {
        large_cluster->createExchangeQueue(ex);
    }
    large_cluster->createConsumerQueue("grpc");
    
    std::atomic<size_t> total_produced{0};
    std::atomic<size_t> total_consumed{0};
    std::atomic<bool> producers_done{false};
    std::atomic<size_t> total_retries{0};  // Track contention
    
    auto start = std::chrono::high_resolution_clock::now();
    
    // 3 producers with production-grade retry logic
    std::vector<std::thread> producers;
    size_t producer_id = 0;
    for (const auto& ex : {"Binance", "Coinbase", "Kraken"}) {
        size_t messages_for_this_producer = num_messages / 3;
        if (producer_id == 0) messages_for_this_producer += num_messages % 3;  // First gets remainder
        producer_id++;
        
        producers.emplace_back([&, ex, messages_for_this_producer]() {
            size_t local_retries = 0;
            
            for (size_t i = 0; i < messages_for_this_producer; i++) {
                OrderBookUpdate update;
                update.exchange = ex;
                update.symbol = "BTCUSDT";
                update.ts = i;
                
                // Exponential backoff with yield threshold
                int backoff = 1;
                int attempts = 0;
                while (!large_cluster->enqueueFromExchange(ex, std::move(update))) {
                    attempts++;
                    local_retries++;
                    
                    // Busy-spin with exponential backoff
                    for (int j = 0; j < backoff; j++) {}
                    backoff = std::min(backoff * 2, 1000);
                    
                    // Yield only after many attempts (reduces context switches)
                    if (attempts > 5000) {
                        std::this_thread::yield();
                        attempts = 0;
                    }
                }
                total_produced++;
            }
            total_retries += local_retries;
        });
    }
    
    // Aggregator with intelligent polling
    std::thread aggregator([&]() {
        auto exchanges = large_cluster->getExchangeNames();
        size_t consecutive_empty = 0;
        
        while (!producers_done || total_consumed < total_produced) {
            bool found_work = false;
            
            for (const auto& ex : exchanges) {
                OrderBookUpdate update;
                if (large_cluster->dequeueFromExchange(ex, update)) {
                    found_work = true;
                    
                    ConsolidatedOrderBook consolidated;
                    consolidated.symbol = update.symbol;
                    consolidated.ts = update.ts;
                    
                    // With large queues, this should almost never fail
                    int retry = 0;
                    while (!large_cluster->enqueueToConsumer("grpc", std::move(consolidated))) {
                        for (int i = 0; i < 100; i++) {}
                        if (++retry > 100) {
                            std::this_thread::yield();
                            retry = 0;
                        }
                    }
                    total_consumed++;
                }
            }
            
            // Adaptive yielding based on work availability
            if (!found_work) {
                consecutive_empty++;
                if (consecutive_empty > 1000) {
                    std::this_thread::yield();
                    consecutive_empty = 0;
                }
            } else {
                consecutive_empty = 0;
            }
        }
    });
    
    for (auto& t : producers) t.join();
    producers_done = true;
    aggregator.join();
    
    auto end = std::chrono::high_resolution_clock::now();
    auto duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end - start).count();
    
    EXPECT_EQ(total_consumed, total_produced);
    EXPECT_EQ(total_produced, num_messages);
    
    // Performance analysis
    double throughput = (num_messages * 1000000.0) / duration_us;
    double avg_retries = static_cast<double>(total_retries) / num_messages;
    
    std::cout << "Heavy Load Performance:" << std::endl;
    std::cout << "  Messages:   " << num_messages << std::endl;
    std::cout << "  Time:       " << duration_us << "μs" << std::endl;
    std::cout << "  Throughput: " << static_cast<int>(throughput) << " msgs/sec" << std::endl;
    std::cout << "  Avg Retries:" << std::fixed << std::setprecision(2) << avg_retries << std::endl;
}


// ============================================================================
// Performance Benchmarks (merged from benchmark_spsc.cpp)
// ============================================================================

// Performance test - validates throughput with realistic data sizes
// Uses same pattern as benchmark_spsc.cpp but scaled for test framework
TEST_F(SPSCQueueClusterTest, PerformanceBenchmark) {
    const size_t num_messages = 1000;  // Balanced: validates perf without timeout
    const size_t message_size = 10;    // 10 price levels per side (realistic)
    
    auto perf_cluster = std::make_unique<SPSCQueueCluster>(4096);
    
    std::vector<std::string> exchange_names = {"Binance", "Coinbase", "Kraken", "Bitfinex", "FTX"};
    for (const auto& ex : exchange_names) {
        perf_cluster->createExchangeQueue(ex);
    }
    perf_cluster->createConsumerQueue("perf_consumer");
    
    std::atomic<size_t> total_produced{0};
    std::atomic<size_t> total_consumed{0};
    std::atomic<bool> producers_done{false};
    
    auto start = std::chrono::high_resolution_clock::now();
    
    // Producers with realistic order book data
    std::vector<std::thread> producers;
    for (size_t i = 0; i < exchange_names.size(); ++i) {
        producers.emplace_back([&, i]() {
            std::random_device rd;
            std::mt19937 gen(rd());
            std::uniform_real_distribution<> price_dist(90000.0, 100000.0);
            std::uniform_real_distribution<> qty_dist(0.1, 10.0);
            
            size_t messages_per_producer = num_messages / exchange_names.size();
            if (i == 0) messages_per_producer += num_messages % exchange_names.size();
            
            for (size_t j = 0; j < messages_per_producer; ++j) {
                OrderBookUpdate update;
                update.exchange = exchange_names[i];
                update.symbol = "BTCUSDT";
                update.ts = j;
                
                // Realistic order book: 20 levels each side
                for (size_t k = 0; k < message_size; ++k) {
                    double bid_price = price_dist(gen) - k * 10.0;
                    double ask_price = price_dist(gen) + 100.0 + k * 10.0;
                    update.bids.emplace_back(bid_price, qty_dist(gen), exchange_names[i], update.ts);
                    update.asks.emplace_back(ask_price, qty_dist(gen), exchange_names[i], update.ts);
                }
                
                // Simple yield like benchmark (fast and efficient)
                while (!perf_cluster->enqueueFromExchange(exchange_names[i], std::move(update))) {
                    std::this_thread::yield();
                }
                total_produced++;
            }
        });
    }
    
    // Aggregator thread
    std::thread aggregator([&]() {
        while (!producers_done || total_consumed < total_produced) {
            bool found_work = false;
            
            for (const auto& ex : exchange_names) {
                OrderBookUpdate update;
                if (perf_cluster->dequeueFromExchange(ex, update)) {
                    found_work = true;
                    
                    // Create consolidated book (realistic processing)
                    ConsolidatedOrderBook consolidated;
                    consolidated.symbol = update.symbol;
                    consolidated.ts = update.ts;
                    consolidated.bids = update.bids;
                    consolidated.asks = update.asks;
                    
                    while (!perf_cluster->enqueueToConsumer("perf_consumer", std::move(consolidated))) {
                        std::this_thread::yield();
                    }
                    total_consumed++;
                }
            }
            
            if (!found_work) {
                std::this_thread::yield();
            }
        }
    });
    
    for (auto& t : producers) t.join();
    producers_done = true;
    aggregator.join();
    
    auto end = std::chrono::high_resolution_clock::now();
    auto duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end - start).count();
    
    EXPECT_EQ(total_consumed, total_produced);
    EXPECT_EQ(total_produced, num_messages);
    
    // Performance metrics
    double throughput = (num_messages * 1000000.0) / duration_us;
    double latency_us = static_cast<double>(duration_us) / num_messages;
    
    std::cout << "\n=== Performance Benchmark Results ===" << std::endl;
    std::cout << "  Exchanges:       " << exchange_names.size() << std::endl;
    std::cout << "  Messages:        " << num_messages << std::endl;
    std::cout << "  Message size:    " << message_size << " levels/side" << std::endl;
    std::cout << "  Duration:        " << duration_us << " μs" << std::endl;
    std::cout << "  Throughput:      " << std::fixed << std::setprecision(0) 
              << throughput << " msgs/sec" << std::endl;
    std::cout << "  Avg latency:     " << std::fixed << std::setprecision(2) 
              << latency_us << " μs/msg" << std::endl;
    
    // Performance expectations (should be fast)
    EXPECT_GT(throughput, 1000.0);  // At least 1k msgs/sec
    EXPECT_LT(latency_us, 10000.0); // Less than 10ms per message
}

// Scalability test - validates performance with different exchange counts
TEST_F(SPSCQueueClusterTest, ScalabilityBenchmark) {
    const size_t num_messages = 500;
    
    std::cout << "\n=== Scalability Benchmark ===" << std::endl;
    std::cout << std::setw(12) << "Exchanges" 
              << std::setw(15) << "Throughput" 
              << std::setw(15) << "Latency(μs)" << std::endl;
    std::cout << std::string(42, '-') << std::endl;
    
    for (size_t num_exchanges : {1, 3, 5}) {  // Test fewer configurations
        auto scale_cluster = std::make_unique<SPSCQueueCluster>(8192);
        
        std::vector<std::string> exchange_names = {"Binance", "Coinbase", "Kraken", 
                                                   "Bitfinex", "FTX", "OKX", "Bybit", "Huobi"};
        std::vector<std::string> active_exchanges;
        
        for (size_t i = 0; i < num_exchanges && i < exchange_names.size(); ++i) {
            active_exchanges.push_back(exchange_names[i]);
            scale_cluster->createExchangeQueue(exchange_names[i]);
        }
        scale_cluster->createConsumerQueue("scale_consumer");
        
        std::atomic<size_t> total_produced{0};
        std::atomic<size_t> total_consumed{0};
        std::atomic<bool> producers_done{false};
        
        auto start = std::chrono::high_resolution_clock::now();
        
        // Producers
        std::vector<std::thread> producers;
        for (size_t i = 0; i < active_exchanges.size(); ++i) {
            producers.emplace_back([&, i]() {
                size_t messages_per_producer = num_messages / active_exchanges.size();
                if (i == 0) messages_per_producer += num_messages % active_exchanges.size();
                
                for (size_t j = 0; j < messages_per_producer; ++j) {
                    OrderBookUpdate update;
                    update.exchange = active_exchanges[i];
                    update.symbol = "BTCUSDT";
                    update.ts = j;
                    
                    while (!scale_cluster->enqueueFromExchange(active_exchanges[i], std::move(update))) {
                        std::this_thread::yield();
                    }
                    total_produced++;
                }
            });
        }
        
        // Consumer
        std::thread consumer([&]() {
            while (!producers_done || total_consumed < total_produced) {
                for (const auto& ex : active_exchanges) {
                    OrderBookUpdate update;
                    if (scale_cluster->dequeueFromExchange(ex, update)) {
                        ConsolidatedOrderBook consolidated;
                        consolidated.symbol = update.symbol;
                        consolidated.ts = update.ts;
                        
                        while (!scale_cluster->enqueueToConsumer("scale_consumer", std::move(consolidated))) {}
                        total_consumed++;
                    }
                }
            }
        });
        
        for (auto& t : producers) t.join();
        producers_done = true;
        consumer.join();
        
        auto end = std::chrono::high_resolution_clock::now();
        auto duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end - start).count();
        
        double throughput = (num_messages * 1000000.0) / duration_us;
        double latency_us = static_cast<double>(duration_us) / num_messages;
        
        std::cout << std::setw(12) << num_exchanges
                  << std::setw(15) << std::fixed << std::setprecision(0) << throughput
                  << std::setw(15) << std::fixed << std::setprecision(2) << latency_us
                  << std::endl;
        
        EXPECT_EQ(total_consumed, total_produced);
    }
}
