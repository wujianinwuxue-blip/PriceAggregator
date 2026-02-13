// benchmark_spsc.cpp
// Comprehensive benchmark for SPSC Queue Cluster architecture
// Tests throughput, latency, and memory efficiency

#include "../common/spsc_queue.h"
#include "../common/SPSCQueueCluster.h"
#include "../common/order_book_data.h"
#include "../common/Logger.h"
#include "../aggregator/OrderBookAggregatorThread.h"
#include <iostream>
#include <iomanip>
#include <chrono>
#include <thread>
#include <vector>
#include <atomic>
#include <random>
#include <numeric>
#include <algorithm>

using namespace aggregator;
using namespace std::chrono;

// Benchmark configuration
struct BenchmarkConfig {
    size_t num_exchanges = 3;
    size_t num_messages = 100000;
    size_t queue_capacity = 2048;
    size_t message_size = 20;  // 20 price levels per update
    bool measure_latency = true;
    bool verbose = false;
};

// Latency statistics
struct LatencyStats {
    double min_us = std::numeric_limits<double>::max();
    double max_us = 0.0;
    double avg_us = 0.0;
    double p50_us = 0.0;
    double p95_us = 0.0;
    double p99_us = 0.0;
    std::vector<double> samples;
    
    void calculate() {
        if (samples.empty()) return;
        
        std::sort(samples.begin(), samples.end());
        min_us = samples.front();
        max_us = samples.back();
        avg_us = std::accumulate(samples.begin(), samples.end(), 0.0) / samples.size();
        
        size_t p50_idx = samples.size() * 50 / 100;
        size_t p95_idx = samples.size() * 95 / 100;
        size_t p99_idx = samples.size() * 99 / 100;
        
        p50_us = samples[p50_idx];
        p95_us = samples[p95_idx];
        p99_us = samples[p99_idx];
    }
    
    void print(const std::string& name) const {
        std::cout << "\n=== " << name << " ===" << std::endl;
        std::cout << "  Min:    " << std::fixed << std::setprecision(2) << min_us << " μs" << std::endl;
        std::cout << "  Avg:    " << std::fixed << std::setprecision(2) << avg_us << " μs" << std::endl;
        std::cout << "  P50:    " << std::fixed << std::setprecision(2) << p50_us << " μs" << std::endl;
        std::cout << "  P95:    " << std::fixed << std::setprecision(2) << p95_us << " μs" << std::endl;
        std::cout << "  P99:    " << std::fixed << std::setprecision(2) << p99_us << " μs" << std::endl;
        std::cout << "  Max:    " << std::fixed << std::setprecision(2) << max_us << " μs" << std::endl;
    }
};

// Benchmark 1: Raw SPSC Queue Performance
void benchmark_raw_spsc(const BenchmarkConfig& config) {
    std::cout << "\n========================================" << std::endl;
    std::cout << "Benchmark 1: Raw SPSC Queue Performance" << std::endl;
    std::cout << "========================================" << std::endl;
    
    SPSCQueue<OrderBookUpdate> queue(config.queue_capacity);
    
    // Producer thread
    std::atomic<bool> producer_done{false};
    LatencyStats enqueue_latency;
    
    std::thread producer([&]() {
        std::random_device rd;
        std::mt19937 gen(rd());
        std::uniform_real_distribution<> price_dist(90000.0, 100000.0);
        std::uniform_real_distribution<> qty_dist(0.1, 10.0);
        
        for (size_t i = 0; i < config.num_messages; ++i) {
            OrderBookUpdate update;
            update.exchange = "TestExchange";
            update.symbol = "BTCUSDT";
            update.ts = duration_cast<milliseconds>(
                system_clock::now().time_since_epoch()).count();
            
            // Generate random order book data
            for (size_t j = 0; j < config.message_size; ++j) {
                update.bids.emplace_back(price_dist(gen), qty_dist(gen), "Test", update.ts);
                update.asks.emplace_back(price_dist(gen) + 100.0, qty_dist(gen), "Test", update.ts);
            }
            
            auto start = high_resolution_clock::now();
            while (!queue.enqueue(std::move(update))) {
                std::this_thread::yield();
            }
            auto end = high_resolution_clock::now();
            
            if (config.measure_latency && i % 100 == 0) {
                double us = duration_cast<nanoseconds>(end - start).count() / 1000.0;
                enqueue_latency.samples.push_back(us);
            }
        }
        producer_done = true;
    });
    
    // Consumer thread
    LatencyStats dequeue_latency;
    size_t messages_consumed = 0;
    
    auto consumer_start = high_resolution_clock::now();
    
    std::thread consumer([&]() {
        OrderBookUpdate update;
        while (!producer_done || !queue.empty()) {
            auto start = high_resolution_clock::now();
            if (queue.dequeue(update)) {
                auto end = high_resolution_clock::now();
                
                messages_consumed++;
                
                if (config.measure_latency && messages_consumed % 100 == 0) {
                    double us = duration_cast<nanoseconds>(end - start).count() / 1000.0;
                    dequeue_latency.samples.push_back(us);
                }
            } else {
                std::this_thread::yield();
            }
        }
    });
    
    producer.join();
    consumer.join();
    
    auto consumer_end = high_resolution_clock::now();
    double total_time_ms = duration_cast<milliseconds>(consumer_end - consumer_start).count();
    double throughput = (messages_consumed * 1000.0) / total_time_ms;
    
    // Calculate statistics
    enqueue_latency.calculate();
    dequeue_latency.calculate();
    
    // Print results
    std::cout << "\nThroughput: " << std::fixed << std::setprecision(0) 
              << throughput << " messages/sec" << std::endl;
    std::cout << "Total messages: " << messages_consumed << std::endl;
    std::cout << "Total time: " << std::fixed << std::setprecision(2) 
              << total_time_ms << " ms" << std::endl;
    
    enqueue_latency.print("Enqueue Latency");
    dequeue_latency.print("Dequeue Latency");
}

// Benchmark 2: SPSC Queue Cluster with Multiple Producers
void benchmark_spsc_cluster(const BenchmarkConfig& config) {
    std::cout << "\n========================================" << std::endl;
    std::cout << "Benchmark 2: SPSC Queue Cluster" << std::endl;
    std::cout << "========================================" << std::endl;
    
    SPSCQueueCluster cluster(config.queue_capacity);
    
    // Create exchange queues
    std::vector<std::string> exchanges = {"Binance", "Coinbase", "Kraken"};
    for (const auto& exchange : exchanges) {
        cluster.createExchangeQueue(exchange);
    }
    
    // Create consumer queue
    cluster.createConsumerQueue("benchmark_consumer");
    
    // Producer threads
    std::atomic<size_t> total_produced{0};
    std::vector<std::thread> producers;
    std::atomic<bool> producers_done{false};
    
    auto producer_start = high_resolution_clock::now();
    
    for (size_t i = 0; i < exchanges.size(); ++i) {
        producers.emplace_back([&, i]() {
            std::random_device rd;
            std::mt19937 gen(rd());
            std::uniform_real_distribution<> price_dist(90000.0, 100000.0);
            std::uniform_real_distribution<> qty_dist(0.1, 10.0);
            
            size_t messages_per_producer = config.num_messages / exchanges.size();
            if (i == 0) messages_per_producer += config.num_messages % exchanges.size();
            
            for (size_t j = 0; j < messages_per_producer; ++j) {
                OrderBookUpdate update;
                update.exchange = exchanges[i];
                update.symbol = "BTCUSDT";
                update.ts = duration_cast<milliseconds>(
                    system_clock::now().time_since_epoch()).count();
                
                for (size_t k = 0; k < config.message_size; ++k) {
                    update.bids.emplace_back(price_dist(gen), qty_dist(gen), exchanges[i], update.ts);
                    update.asks.emplace_back(price_dist(gen) + 100.0, qty_dist(gen), exchanges[i], update.ts);
                }
                
                while (!cluster.enqueueFromExchange(exchanges[i], std::move(update))) {
                    std::this_thread::yield();
                }
                total_produced++;
            }
        });
    }
    
    // Consumer thread (simulates aggregator)
    std::atomic<size_t> total_consumed{0};
    LatencyStats end_to_end_latency;
    
    std::thread consumer([&]() {
        OrderBookUpdate update;
        while (!producers_done || total_consumed < total_produced) {
            for (const auto& exchange : exchanges) {
                auto start = high_resolution_clock::now();
                if (cluster.dequeueFromExchange(exchange, update)) {
                    auto end = high_resolution_clock::now();
                    total_consumed++;
                    
                    if (config.measure_latency && total_consumed % 100 == 0) {
                        double us = duration_cast<nanoseconds>(end - start).count() / 1000.0;
                        end_to_end_latency.samples.push_back(us);
                    }
                }
            }
        }
    });
    
    // Wait for producers
    for (auto& thread : producers) {
        thread.join();
    }
    producers_done = true;
    
    auto producer_end = high_resolution_clock::now();
    
    // Wait for consumer
    consumer.join();
    
    double total_time_ms = duration_cast<milliseconds>(producer_end - producer_start).count();
    double throughput = (total_produced.load() * 1000.0) / total_time_ms;
    
    end_to_end_latency.calculate();
    
    // Print results
    std::cout << "\nNumber of exchanges: " << exchanges.size() << std::endl;
    std::cout << "Total messages produced: " << total_produced << std::endl;
    std::cout << "Total messages consumed: " << total_consumed << std::endl;
    std::cout << "Aggregate throughput: " << std::fixed << std::setprecision(0) 
              << throughput << " messages/sec" << std::endl;
    std::cout << "Per-exchange throughput: " << std::fixed << std::setprecision(0) 
              << throughput / exchanges.size() << " messages/sec" << std::endl;
    std::cout << "Total time: " << std::fixed << std::setprecision(2) 
              << total_time_ms << " ms" << std::endl;
    
    end_to_end_latency.print("End-to-End Latency");
}

// Benchmark 3: Full System with Aggregator Thread
void benchmark_full_system(const BenchmarkConfig& config) {
    std::cout << "\n========================================" << std::endl;
    std::cout << "Benchmark 3: Full System with Aggregator" << std::endl;
    std::cout << "========================================" << std::endl;
    
    // Create SPSC queue cluster
    SPSCQueueCluster cluster(config.queue_capacity);
    
    // Create exchange queues dynamically based on config
    std::vector<std::string> exchange_names = {"Binance", "Coinbase", "Kraken", "Bitfinex", "FTX", "OKX", "Bybit", "Huobi"};
    std::vector<std::string> exchanges;
    
    size_t num_exchanges = std::min(config.num_exchanges, exchange_names.size());
    for (size_t i = 0; i < num_exchanges; ++i) {
        exchanges.push_back(exchange_names[i]);
        cluster.createExchangeQueue(exchange_names[i]);
    }
    
    // Create consumer queue
    cluster.createConsumerQueue("benchmark_consumer");
    
    // Create aggregator thread
    AggregatorConfig agg_config;
    agg_config.poll_interval_us = 10;  // Aggressive polling for benchmark
    agg_config.enable_statistics = false;
    
    OrderBookAggregatorThread aggregator(cluster, "BTCUSDT", agg_config);
    aggregator.start();
    
    // Producer threads
    std::atomic<size_t> total_produced{0};
    std::vector<std::thread> producers;
    std::atomic<bool> producers_done{false};
    
    auto start_time = high_resolution_clock::now();
    
    for (size_t i = 0; i < exchanges.size(); ++i) {
        producers.emplace_back([&, i]() {
            std::random_device rd;
            std::mt19937 gen(rd());
            std::uniform_real_distribution<> price_dist(90000.0, 100000.0);
            std::uniform_real_distribution<> qty_dist(0.1, 10.0);
            
            size_t messages_per_producer = config.num_messages / exchanges.size();
            if (i == 0) messages_per_producer += config.num_messages % exchanges.size();
            
            for (size_t j = 0; j < messages_per_producer; ++j) {
                OrderBookUpdate update;
                update.exchange = exchanges[i];
                update.symbol = "BTCUSDT";
                update.ts = duration_cast<milliseconds>(
                    system_clock::now().time_since_epoch()).count();
                
                for (size_t k = 0; k < config.message_size; ++k) {
                    update.bids.emplace_back(price_dist(gen), qty_dist(gen), exchanges[i], update.ts);
                    update.asks.emplace_back(price_dist(gen) + 100.0, qty_dist(gen), exchanges[i], update.ts);
                }
                
                while (!cluster.enqueueFromExchange(exchanges[i], std::move(update))) {
                    std::this_thread::yield();
                }
                total_produced++;
            }
        });
    }
    
    // Consumer thread
    std::atomic<size_t> total_consumed{0};
    LatencyStats consumer_latency;
    
    std::thread consumer([&]() {
        ConsolidatedOrderBook consolidated;
        while (total_consumed < total_produced || !cluster.isConsumerQueueEmpty("benchmark_consumer")) {
            auto start = high_resolution_clock::now();
            if (cluster.dequeueFromConsumer("benchmark_consumer", consolidated)) {
                auto end = high_resolution_clock::now();
                total_consumed++;
                
                if (config.measure_latency && total_consumed % 100 == 0) {
                    double us = duration_cast<nanoseconds>(end - start).count() / 1000.0;
                    consumer_latency.samples.push_back(us);
                }
            } else {
                std::this_thread::sleep_for(microseconds(10));
            }
        }
    });
    
    // Wait for producers
    for (auto& thread : producers) {
        thread.join();
    }
    producers_done = true;
    
    // Wait for consumer
    consumer.join();
    
    auto end_time = high_resolution_clock::now();
    
    // Stop aggregator
    aggregator.stop();
    
    double total_time_ms = duration_cast<milliseconds>(end_time - start_time).count();
    double throughput = (total_consumed.load() * 1000.0) / total_time_ms;
    
    consumer_latency.calculate();
    
    auto stats = aggregator.getStatistics();
    
    // Print results
    std::cout << "\nTotal messages produced: " << total_produced << std::endl;
    std::cout << "Total consolidations consumed: " << total_consumed << std::endl;
    std::cout << "Aggregator processed: " << stats.total_updates_processed << std::endl;
    std::cout << "Aggregator published: " << stats.total_consolidations_published << std::endl;
    std::cout << "System throughput: " << std::fixed << std::setprecision(0) 
              << throughput << " consolidations/sec" << std::endl;
    std::cout << "Total time: " << std::fixed << std::setprecision(2) 
              << total_time_ms << " ms" << std::endl;
    
    consumer_latency.print("Consumer Latency");
}

int main(int argc, char** argv) {
    BenchmarkConfig config;
    
    // Parse command line arguments
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--messages" && i + 1 < argc) {
            config.num_messages = std::stoul(argv[++i]);
        } else if (arg == "--exchanges" && i + 1 < argc) {
            config.num_exchanges = std::stoul(argv[++i]);
        } else if (arg == "--capacity" && i + 1 < argc) {
            config.queue_capacity = std::stoul(argv[++i]);
        } else if (arg == "--no-latency") {
            config.measure_latency = false;
        } else if (arg == "--verbose") {
            config.verbose = true;
        }
    }
    
    std::cout << "\n╔════════════════════════════════════════╗" << std::endl;
    std::cout << "║  SPSC Queue Cluster Benchmark Suite   ║" << std::endl;
    std::cout << "╚════════════════════════════════════════╝" << std::endl;
    
    std::cout << "\nConfiguration:" << std::endl;
    std::cout << "  Messages: " << config.num_messages << std::endl;
    std::cout << "  Exchanges: " << config.num_exchanges << std::endl;
    std::cout << "  Queue capacity: " << config.queue_capacity << std::endl;
    std::cout << "  Message size: " << config.message_size << " levels" << std::endl;
    std::cout << "  Measure latency: " << (config.measure_latency ? "Yes" : "No") << std::endl;
    
    // Run benchmarks
    benchmark_raw_spsc(config);
    benchmark_spsc_cluster(config);
    benchmark_full_system(config);
    
    std::cout << "\n╔════════════════════════════════════════╗" << std::endl;
    std::cout << "║      Benchmark Complete!               ║" << std::endl;
    std::cout << "╚════════════════════════════════════════╝\n" << std::endl;
    
    return 0;
}
