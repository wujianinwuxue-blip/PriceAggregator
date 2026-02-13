#pragma once

#include <string>
#include <vector>
#include <map>
#include <memory>
#include <stdexcept>
#include <fstream>
#include <sstream>

namespace aggregator {

// Configuration exception
class ConfigException : public std::runtime_error {
public:
    explicit ConfigException(const std::string& message) 
        : std::runtime_error(message) {}
};

// Exchange configuration
struct ExchangeConfig {
    std::string name;
    std::string url;
    bool enabled = true;
    int order_book_depth = 100;      // Number of order book levels to process
    int reconnect_delay_ms = 5000;
    int max_reconnect_attempts = 0;  // 0 = infinite
    double base_price = 95000.0;     // For mock connectors
    double volatility = 0.001;        // For mock connectors
};

// Queue configuration
struct QueueConfig {
    size_t capacity = 1024;
    size_t exchange_queue_capacity = 1024;
    size_t consumer_queue_capacity = 1024;
};

// Aggregator configuration
struct AggregatorThreadConfig {
    size_t poll_interval_us = 100;
    bool enable_cpu_binding = false;
    int cpu_core = 1;
    bool enable_statistics = true;
    size_t stats_interval_ms = 5000;
};

// gRPC server configuration
struct GrpcConfig {
    std::string host = "0.0.0.0";
    int port = 50051;
    int max_concurrent_streams = 100;
    int keepalive_time_ms = 10000;
    int keepalive_timeout_ms = 5000;
};

// Logging configuration
struct LogConfig {
    enum class Level {
        TRACE,
        DEBUG,
        INFO,
        WARNING,
        ERROR,
        FATAL
    };
    
    Level level = Level::INFO;
    std::string output = "console";  // console, file, or path
    bool enable_timestamps = true;
    bool enable_thread_id = true;
};

// Monitoring configuration
struct MonitoringConfig {
    bool enabled = false;
    int stats_interval_ms = 5000;
    std::string metrics_endpoint = "";
    bool enable_prometheus = false;
    int prometheus_port = 9090;
};

// Main application configuration
class Config {
public:
    // Load configuration from file
    static Config loadFromFile(const std::string& filename);
    
    // Load configuration from environment variables
    static Config loadFromEnvironment();
    
    // Create default configuration
    static Config createDefault();
    
    // Validate configuration
    void validate() const;
    
    // Save configuration to file
    void saveToFile(const std::string& filename) const;
    
    // Getters
    const std::string& getSymbol() const { return symbol_; }
    bool useMockMode() const { return use_mock_mode_; }
    const std::vector<ExchangeConfig>& getExchanges() const { return exchanges_; }
    const QueueConfig& getQueueConfig() const { return queue_config_; }
    const AggregatorThreadConfig& getAggregatorConfig() const { return aggregator_config_; }
    const GrpcConfig& getGrpcConfig() const { return grpc_config_; }
    const LogConfig& getLogConfig() const { return log_config_; }
    const MonitoringConfig& getMonitoringConfig() const { return monitoring_config_; }
    
    // Setters
    void setSymbol(const std::string& symbol) { symbol_ = symbol; }
    void setMockMode(bool enabled) { use_mock_mode_ = enabled; }
    void addExchange(const ExchangeConfig& exchange) { exchanges_.push_back(exchange); }
    void setQueueConfig(const QueueConfig& config) { queue_config_ = config; }
    void setAggregatorConfig(const AggregatorThreadConfig& config) { aggregator_config_ = config; }
    void setGrpcConfig(const GrpcConfig& config) { grpc_config_ = config; }
    void setLogConfig(const LogConfig& config) { log_config_ = config; }
    void setMonitoringConfig(const MonitoringConfig& config) { monitoring_config_ = config; }
    
private:
    std::string symbol_ = "BTCUSDT";
    bool use_mock_mode_ = false;
    
    std::vector<ExchangeConfig> exchanges_;
    QueueConfig queue_config_;
    AggregatorThreadConfig aggregator_config_;
    GrpcConfig grpc_config_;
    LogConfig log_config_;
    MonitoringConfig monitoring_config_;
    
    // Helper functions for parsing
    static std::string trim(const std::string& str);
    static std::vector<std::string> split(const std::string& str, char delimiter);
    static std::map<std::string, std::string> parseKeyValuePairs(const std::string& content);
    static LogConfig::Level parseLogLevel(const std::string& level);
};

} // namespace aggregator
