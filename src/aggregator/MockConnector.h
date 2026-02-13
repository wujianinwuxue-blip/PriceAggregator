#pragma once

#include "../common/ExchangeConnector.h"
#include <random>
#include <chrono>

namespace aggregator {

class MockConnector : public ExchangeConnector {
public:
    // Callback mode constructor (legacy)
    explicit MockConnector(const std::string& exchange_name = "MockExchange",
                           double base_price = 95000.0,
                           double volatility = 0.001);
    
    // SPSC mode constructor (high-performance)
    MockConnector(const std::string& exchange_name,
                  SPSCQueueCluster* queue_cluster,
                  const std::string& symbol,
                  double base_price = 95000.0,
                  double volatility = 0.001);
    
    ~MockConnector() override;
    
    void start() override;
    void stop() override;
    
    // Configuration
    void setUpdateInterval(int milliseconds) { update_interval_ms_ = milliseconds; }
    void setBookDepth(int depth) { book_depth_ = depth; }
    void setSpread(double spread_bps) { spread_bps_ = spread_bps; }
    
private:
    void run();
    void generateOrderBook();
    
    double base_price_;
    double volatility_;
    double current_mid_price_;
    int update_interval_ms_;
    int book_depth_;
    double spread_bps_; // Spread in basis points
    
    std::mt19937 rng_;
    std::normal_distribution<double> price_dist_;
    std::uniform_real_distribution<double> quantity_dist_;
};

} // namespace aggregator
