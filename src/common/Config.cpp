#include "Config.h"
#include <algorithm>
#include <iostream>
#include <cstdlib>

namespace aggregator {

// Helper function to trim whitespace
std::string Config::trim(const std::string& str) {
    size_t first = str.find_first_not_of(" \t\n\r");
    if (first == std::string::npos) return "";
    size_t last = str.find_last_not_of(" \t\n\r");
    return str.substr(first, last - first + 1);
}

// Helper function to split string
std::vector<std::string> Config::split(const std::string& str, char delimiter) {
    std::vector<std::string> tokens;
    std::stringstream ss(str);
    std::string token;
    while (std::getline(ss, token, delimiter)) {
        tokens.push_back(trim(token));
    }
    return tokens;
}

// Parse log level from string
LogConfig::Level Config::parseLogLevel(const std::string& level) {
    std::string upper = level;
    std::transform(upper.begin(), upper.end(), upper.begin(), ::toupper);
    
    if (upper == "TRACE") return LogConfig::Level::TRACE;
    if (upper == "DEBUG") return LogConfig::Level::DEBUG;
    if (upper == "INFO") return LogConfig::Level::INFO;
    if (upper == "WARNING" || upper == "WARN") return LogConfig::Level::WARNING;
    if (upper == "ERROR") return LogConfig::Level::ERROR;
    if (upper == "FATAL") return LogConfig::Level::FATAL;
    
    return LogConfig::Level::INFO;
}

// Parse simple key=value configuration file
std::map<std::string, std::string> Config::parseKeyValuePairs(const std::string& content) {
    std::map<std::string, std::string> pairs;
    std::istringstream stream(content);
    std::string line;
    
    while (std::getline(stream, line)) {
        line = trim(line);
        
        // Skip empty lines and comments
        if (line.empty() || line[0] == '#') {
            continue;
        }
        
        // Parse key=value
        size_t eq_pos = line.find('=');
        if (eq_pos != std::string::npos) {
            std::string key = trim(line.substr(0, eq_pos));
            std::string value = trim(line.substr(eq_pos + 1));
            
            // Remove quotes if present
            if (value.length() >= 2 && value.front() == '"' && value.back() == '"') {
                value = value.substr(1, value.length() - 2);
            }
            
            pairs[key] = value;
        }
    }
    
    return pairs;
}

// Load configuration from file
Config Config::loadFromFile(const std::string& filename) {
    std::ifstream file(filename);
    if (!file.is_open()) {
        throw ConfigException("Cannot open config file: " + filename);
    }
    
    std::stringstream buffer;
    buffer << file.rdbuf();
    std::string content = buffer.str();
    
    auto pairs = parseKeyValuePairs(content);
    
    Config config = createDefault();
    
    // Parse symbol
    if (pairs.count("symbol")) {
        config.symbol_ = pairs["symbol"];
    }
    
    // Parse mock mode
    if (pairs.count("mock_mode")) {
        std::string value = pairs["mock_mode"];
        std::transform(value.begin(), value.end(), value.begin(), ::tolower);
        config.use_mock_mode_ = (value == "true" || value == "1" || value == "yes");
    }
    
    // Parse exchanges
    if (pairs.count("exchanges")) {
        config.exchanges_.clear();
        auto exchange_names = split(pairs["exchanges"], ',');
        for (const auto& name : exchange_names) {
            ExchangeConfig ex;
            ex.name = name;
            ex.enabled = true;
            
            // Look for exchange-specific settings
            std::string prefix = "exchange." + name + ".";
            if (pairs.count(prefix + "url")) {
                ex.url = pairs[prefix + "url"];
            }
            if (pairs.count(prefix + "order_book_depth")) {
                ex.order_book_depth = std::stoi(pairs[prefix + "order_book_depth"]);
            }
            if (pairs.count(prefix + "reconnect_delay_ms")) {
                ex.reconnect_delay_ms = std::stoi(pairs[prefix + "reconnect_delay_ms"]);
            }
            if (pairs.count(prefix + "base_price")) {
                ex.base_price = std::stod(pairs[prefix + "base_price"]);
            }
            if (pairs.count(prefix + "enabled")) {
                std::string val = pairs[prefix + "enabled"];
                std::transform(val.begin(), val.end(), val.begin(), ::tolower);
                ex.enabled = (val == "true" || val == "1" || val == "yes");
            }
            
            config.exchanges_.push_back(ex);
        }
    }
    
    // Parse queue configuration
    if (pairs.count("queue.capacity")) {
        config.queue_config_.capacity = std::stoull(pairs["queue.capacity"]);
    }
    if (pairs.count("queue.exchange_capacity")) {
        config.queue_config_.exchange_queue_capacity = std::stoull(pairs["queue.exchange_capacity"]);
    }
    if (pairs.count("queue.consumer_capacity")) {
        config.queue_config_.consumer_queue_capacity = std::stoull(pairs["queue.consumer_capacity"]);
    }
    
    // Parse aggregator configuration
    if (pairs.count("aggregator.poll_interval_us")) {
        config.aggregator_config_.poll_interval_us = std::stoull(pairs["aggregator.poll_interval_us"]);
    }
    if (pairs.count("aggregator.enable_cpu_binding")) {
        std::string val = pairs["aggregator.enable_cpu_binding"];
        std::transform(val.begin(), val.end(), val.begin(), ::tolower);
        config.aggregator_config_.enable_cpu_binding = (val == "true" || val == "1");
    }
    if (pairs.count("aggregator.cpu_core")) {
        config.aggregator_config_.cpu_core = std::stoi(pairs["aggregator.cpu_core"]);
    }
    if (pairs.count("aggregator.enable_statistics")) {
        std::string val = pairs["aggregator.enable_statistics"];
        std::transform(val.begin(), val.end(), val.begin(), ::tolower);
        config.aggregator_config_.enable_statistics = (val == "true" || val == "1");
    }
    if (pairs.count("aggregator.stats_interval_ms")) {
        config.aggregator_config_.stats_interval_ms = std::stoull(pairs["aggregator.stats_interval_ms"]);
    }
    
    // Parse gRPC configuration
    if (pairs.count("grpc.host")) {
        config.grpc_config_.host = pairs["grpc.host"];
    }
    if (pairs.count("grpc.port")) {
        config.grpc_config_.port = std::stoi(pairs["grpc.port"]);
    }
    if (pairs.count("grpc.max_concurrent_streams")) {
        config.grpc_config_.max_concurrent_streams = std::stoi(pairs["grpc.max_concurrent_streams"]);
    }
    
    // Parse logging configuration
    if (pairs.count("log.level")) {
        config.log_config_.level = parseLogLevel(pairs["log.level"]);
    }
    if (pairs.count("log.output")) {
        config.log_config_.output = pairs["log.output"];
    }
    if (pairs.count("log.enable_timestamps")) {
        std::string val = pairs["log.enable_timestamps"];
        std::transform(val.begin(), val.end(), val.begin(), ::tolower);
        config.log_config_.enable_timestamps = (val == "true" || val == "1");
    }
    
    // Parse monitoring configuration
    if (pairs.count("monitoring.enabled")) {
        std::string val = pairs["monitoring.enabled"];
        std::transform(val.begin(), val.end(), val.begin(), ::tolower);
        config.monitoring_config_.enabled = (val == "true" || val == "1");
    }
    if (pairs.count("monitoring.stats_interval_ms")) {
        config.monitoring_config_.stats_interval_ms = std::stoi(pairs["monitoring.stats_interval_ms"]);
    }
    if (pairs.count("monitoring.enable_prometheus")) {
        std::string val = pairs["monitoring.enable_prometheus"];
        std::transform(val.begin(), val.end(), val.begin(), ::tolower);
        config.monitoring_config_.enable_prometheus = (val == "true" || val == "1");
    }
    if (pairs.count("monitoring.prometheus_port")) {
        config.monitoring_config_.prometheus_port = std::stoi(pairs["monitoring.prometheus_port"]);
    }
    
    config.validate();
    return config;
}

// Load configuration from environment variables
Config Config::loadFromEnvironment() {
    Config config = createDefault();
    
    // Check for environment variables
    if (const char* symbol = std::getenv("SYMBOL")) {
        config.symbol_ = symbol;
    }
    
    if (const char* mock_mode = std::getenv("MOCK_MODE")) {
        std::string value(mock_mode);
        std::transform(value.begin(), value.end(), value.begin(), ::tolower);
        config.use_mock_mode_ = (value == "true" || value == "1" || value == "yes");
    }
    
    if (const char* use_mock = std::getenv("USE_MOCK_DATA")) {
        std::string value(use_mock);
        std::transform(value.begin(), value.end(), value.begin(), ::tolower);
        config.use_mock_mode_ = (value == "true" || value == "1" || value == "yes");
    }
    
    if (const char* grpc_port = std::getenv("GRPC_PORT")) {
        config.grpc_config_.port = std::stoi(grpc_port);
    }
    
    if (const char* log_level = std::getenv("LOG_LEVEL")) {
        config.log_config_.level = parseLogLevel(log_level);
    }
    
    if (const char* queue_size = std::getenv("QUEUE_SIZE")) {
        config.queue_config_.capacity = std::stoull(queue_size);
    }
    
    config.validate();
    return config;
}

// Create default configuration
Config Config::createDefault() {
    Config config;
    
    // Default exchanges (real exchanges)
    ExchangeConfig binance;
    binance.name = "Binance";
    binance.url = "wss://stream.binance.com/ws/btcusdt@depth20@100ms";
    binance.enabled = true;
    binance.order_book_depth = 100;
    binance.reconnect_delay_ms = 5000;
    config.exchanges_.push_back(binance);
    
    ExchangeConfig coinbase;
    coinbase.name = "Coinbase";
    coinbase.url = "wss://advanced-trade-ws.coinbase.com";
    coinbase.enabled = true;
    coinbase.order_book_depth = 100;
    coinbase.reconnect_delay_ms = 5000;
    config.exchanges_.push_back(coinbase);
    
    ExchangeConfig kraken;
    kraken.name = "Kraken";
    kraken.url = "wss://ws.kraken.com";
    kraken.enabled = true;
    kraken.order_book_depth = 100;
    kraken.reconnect_delay_ms = 5000;
    config.exchanges_.push_back(kraken);
    
    // Default queue config
    config.queue_config_.capacity = 1024;
    config.queue_config_.exchange_queue_capacity = 1024;
    config.queue_config_.consumer_queue_capacity = 1024;
    
    // Default aggregator config
    config.aggregator_config_.poll_interval_us = 100;
    config.aggregator_config_.enable_cpu_binding = false;
    config.aggregator_config_.cpu_core = 1;
    config.aggregator_config_.enable_statistics = true;
    config.aggregator_config_.stats_interval_ms = 5000;
    
    // Default gRPC config
    config.grpc_config_.host = "0.0.0.0";
    config.grpc_config_.port = 50051;
    config.grpc_config_.max_concurrent_streams = 100;
    
    // Default log config
    config.log_config_.level = LogConfig::Level::INFO;
    config.log_config_.output = "console";
    config.log_config_.enable_timestamps = true;
    config.log_config_.enable_thread_id = true;
    
    // Default monitoring config
    config.monitoring_config_.enabled = false;
    config.monitoring_config_.stats_interval_ms = 5000;
    
    return config;
}

// Validate configuration
void Config::validate() const {
    if (symbol_.empty()) {
        throw ConfigException("Symbol cannot be empty");
    }
    
    if (!use_mock_mode_ && exchanges_.empty()) {
        throw ConfigException("At least one exchange must be configured in non-mock mode");
    }
    
    if (queue_config_.capacity < 16) {
        throw ConfigException("Queue capacity must be at least 16");
    }
    
    if (grpc_config_.port <= 0 || grpc_config_.port > 65535) {
        throw ConfigException("Invalid gRPC port: " + std::to_string(grpc_config_.port));
    }
    
    if (aggregator_config_.poll_interval_us == 0) {
        throw ConfigException("Poll interval must be greater than 0");
    }
}

// Save configuration to file
void Config::saveToFile(const std::string& filename) const {
    std::ofstream file(filename);
    if (!file.is_open()) {
        throw ConfigException("Cannot create config file: " + filename);
    }
    
    file << "# PriceAggregator Configuration\n";
    file << "# Generated configuration file\n\n";
    
    file << "# Trading symbol\n";
    file << "symbol = \"" << symbol_ << "\"\n\n";
    
    file << "# Mock mode (use simulated data instead of live exchanges)\n";
    file << "mock_mode = " << (use_mock_mode_ ? "true" : "false") << "\n\n";
    
    file << "# Exchanges\n";
    file << "exchanges = ";
    for (size_t i = 0; i < exchanges_.size(); i++) {
        if (i > 0) file << ", ";
        file << exchanges_[i].name;
    }
    file << "\n\n";
    
    for (const auto& ex : exchanges_) {
        file << "exchange." << ex.name << ".url = \"" << ex.url << "\"\n";
        file << "exchange." << ex.name << ".enabled = " << (ex.enabled ? "true" : "false") << "\n";
        file << "exchange." << ex.name << ".order_book_depth = " << ex.order_book_depth << "\n";
        file << "exchange." << ex.name << ".reconnect_delay_ms = " << ex.reconnect_delay_ms << "\n";
        file << "exchange." << ex.name << ".base_price = " << ex.base_price << "\n";
        file << "\n";
    }
    
    file << "# Queue configuration\n";
    file << "queue.capacity = " << queue_config_.capacity << "\n";
    file << "queue.exchange_capacity = " << queue_config_.exchange_queue_capacity << "\n";
    file << "queue.consumer_capacity = " << queue_config_.consumer_queue_capacity << "\n\n";
    
    file << "# Aggregator configuration\n";
    file << "aggregator.poll_interval_us = " << aggregator_config_.poll_interval_us << "\n";
    file << "aggregator.enable_cpu_binding = " << (aggregator_config_.enable_cpu_binding ? "true" : "false") << "\n";
    file << "aggregator.cpu_core = " << aggregator_config_.cpu_core << "\n";
    file << "aggregator.enable_statistics = " << (aggregator_config_.enable_statistics ? "true" : "false") << "\n";
    file << "aggregator.stats_interval_ms = " << aggregator_config_.stats_interval_ms << "\n\n";
    
    file << "# gRPC server configuration\n";
    file << "grpc.host = \"" << grpc_config_.host << "\"\n";
    file << "grpc.port = " << grpc_config_.port << "\n";
    file << "grpc.max_concurrent_streams = " << grpc_config_.max_concurrent_streams << "\n\n";
    
    file << "# Logging configuration\n";
    file << "log.level = INFO\n";
    file << "log.output = \"" << log_config_.output << "\"\n";
    file << "log.enable_timestamps = " << (log_config_.enable_timestamps ? "true" : "false") << "\n\n";
    
    file << "# Monitoring configuration\n";
    file << "monitoring.enabled = " << (monitoring_config_.enabled ? "true" : "false") << "\n";
    file << "monitoring.stats_interval_ms = " << monitoring_config_.stats_interval_ms << "\n";
    file << "monitoring.enable_prometheus = " << (monitoring_config_.enable_prometheus ? "true" : "false") << "\n";
    file << "monitoring.prometheus_port = " << monitoring_config_.prometheus_port << "\n";
    
    file.close();
}

} // namespace aggregator
