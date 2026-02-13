// test_config.cpp
// Unit tests for configuration management
// Tests config file parsing, validation, and environment variable loading

#include "../../src/common/Config.h"
#include <gtest/gtest.h>
#include <fstream>
#include <cstdlib>

using namespace aggregator;

class ConfigTest : public ::testing::Test {
protected:
    void SetUp() override {
        // Create temporary config files for testing
        test_config_file_ = "/tmp/test_config.conf";
    }
    
    void TearDown() override {
        // Clean up temporary files
        std::remove(test_config_file_.c_str());
        
        // Clean up environment variables
        unsetenv("SYMBOL");
        unsetenv("MOCK_MODE");
        unsetenv("GRPC_PORT");
        unsetenv("LOG_LEVEL");
        unsetenv("QUEUE_SIZE");
    }
    
    void createTestConfigFile(const std::string& content) {
        std::ofstream file(test_config_file_);
        file << content;
        file.close();
    }
    
    std::string test_config_file_;
};

// ============================================================================
// Default Configuration Tests
// ============================================================================

TEST_F(ConfigTest, CreateDefault) {
    Config config = Config::createDefault();
    
    EXPECT_EQ(config.getSymbol(), "BTCUSDT");
    EXPECT_FALSE(config.useMockMode());
    EXPECT_EQ(config.getExchanges().size(), 3);  // Binance, Coinbase, Kraken
    EXPECT_EQ(config.getQueueConfig().capacity, 1024);
    EXPECT_EQ(config.getGrpcConfig().port, 50051);
}

TEST_F(ConfigTest, DefaultExchangesConfiguration) {
    Config config = Config::createDefault();
    auto exchanges = config.getExchanges();
    
    EXPECT_EQ(exchanges.size(), 3);
    
    // Check Binance
    auto binance = exchanges[0];
    EXPECT_EQ(binance.name, "Binance");
    EXPECT_TRUE(binance.enabled);
    EXPECT_EQ(binance.reconnect_delay_ms, 5000);
    
    // Check Coinbase
    auto coinbase = exchanges[1];
    EXPECT_EQ(coinbase.name, "Coinbase");
    EXPECT_TRUE(coinbase.enabled);
    
    // Check Kraken
    auto kraken = exchanges[2];
    EXPECT_EQ(kraken.name, "Kraken");
    EXPECT_TRUE(kraken.enabled);
}

TEST_F(ConfigTest, DefaultValidation) {
    Config config = Config::createDefault();
    
    // Should not throw
    EXPECT_NO_THROW(config.validate());
}

// ============================================================================
// File Loading Tests
// ============================================================================

TEST_F(ConfigTest, LoadBasicConfig) {
    std::string content = R"(
symbol = "ETHUSDT"
mock_mode = true
)";
    createTestConfigFile(content);
    
    Config config = Config::loadFromFile(test_config_file_);
    
    EXPECT_EQ(config.getSymbol(), "ETHUSDT");
    EXPECT_TRUE(config.useMockMode());
}

TEST_F(ConfigTest, LoadExchangesConfig) {
    std::string content = R"(
symbol = "BTCUSDT"
exchanges = Exchange1, Exchange2

exchange.Exchange1.url = "wss://test1.com"
exchange.Exchange1.enabled = true
exchange.Exchange1.reconnect_delay_ms = 3000
exchange.Exchange1.base_price = 100000.0

exchange.Exchange2.url = "wss://test2.com"
exchange.Exchange2.enabled = false
exchange.Exchange2.reconnect_delay_ms = 2000
)";
    createTestConfigFile(content);
    
    Config config = Config::loadFromFile(test_config_file_);
    auto exchanges = config.getExchanges();
    
    EXPECT_EQ(exchanges.size(), 2);
    
    EXPECT_EQ(exchanges[0].name, "Exchange1");
    EXPECT_EQ(exchanges[0].url, "wss://test1.com");
    EXPECT_TRUE(exchanges[0].enabled);
    EXPECT_EQ(exchanges[0].reconnect_delay_ms, 3000);
    EXPECT_DOUBLE_EQ(exchanges[0].base_price, 100000.0);
    
    EXPECT_EQ(exchanges[1].name, "Exchange2");
    EXPECT_FALSE(exchanges[1].enabled);
    EXPECT_EQ(exchanges[1].reconnect_delay_ms, 2000);
}

TEST_F(ConfigTest, LoadQueueConfig) {
    std::string content = R"(
symbol = "BTCUSDT"
queue.capacity = 2048
queue.exchange_capacity = 4096
queue.consumer_capacity = 512
)";
    createTestConfigFile(content);
    
    Config config = Config::loadFromFile(test_config_file_);
    auto queue_config = config.getQueueConfig();
    
    EXPECT_EQ(queue_config.capacity, 2048);
    EXPECT_EQ(queue_config.exchange_queue_capacity, 4096);
    EXPECT_EQ(queue_config.consumer_queue_capacity, 512);
}

TEST_F(ConfigTest, LoadAggregatorConfig) {
    std::string content = R"(
symbol = "BTCUSDT"
aggregator.poll_interval_us = 50
aggregator.enable_cpu_binding = true
aggregator.cpu_core = 3
aggregator.enable_statistics = false
aggregator.stats_interval_ms = 10000
)";
    createTestConfigFile(content);
    
    Config config = Config::loadFromFile(test_config_file_);
    auto agg_config = config.getAggregatorConfig();
    
    EXPECT_EQ(agg_config.poll_interval_us, 50);
    EXPECT_TRUE(agg_config.enable_cpu_binding);
    EXPECT_EQ(agg_config.cpu_core, 3);
    EXPECT_FALSE(agg_config.enable_statistics);
    EXPECT_EQ(agg_config.stats_interval_ms, 10000);
}

TEST_F(ConfigTest, LoadGrpcConfig) {
    std::string content = R"(
symbol = "BTCUSDT"
grpc.host = "127.0.0.1"
grpc.port = 9999
grpc.max_concurrent_streams = 500
)";
    createTestConfigFile(content);
    
    Config config = Config::loadFromFile(test_config_file_);
    auto grpc_config = config.getGrpcConfig();
    
    EXPECT_EQ(grpc_config.host, "127.0.0.1");
    EXPECT_EQ(grpc_config.port, 9999);
    EXPECT_EQ(grpc_config.max_concurrent_streams, 500);
}

TEST_F(ConfigTest, LoadLogConfig) {
    std::string content = R"(
symbol = "BTCUSDT"
log.level = DEBUG
log.output = "/var/log/aggregator.log"
log.enable_timestamps = false
)";
    createTestConfigFile(content);
    
    Config config = Config::loadFromFile(test_config_file_);
    auto log_config = config.getLogConfig();
        
    EXPECT_EQ(log_config.output, "/var/log/aggregator.log");
    EXPECT_FALSE(log_config.enable_timestamps);
}

TEST_F(ConfigTest, LoadMonitoringConfig) {
    std::string content = R"(
symbol = "BTCUSDT"
monitoring.enabled = true
monitoring.stats_interval_ms = 2000
monitoring.enable_prometheus = true
monitoring.prometheus_port = 8080
)";
    createTestConfigFile(content);
    
    Config config = Config::loadFromFile(test_config_file_);
    auto mon_config = config.getMonitoringConfig();
    
    EXPECT_TRUE(mon_config.enabled);
    EXPECT_EQ(mon_config.stats_interval_ms, 2000);
    EXPECT_TRUE(mon_config.enable_prometheus);
    EXPECT_EQ(mon_config.prometheus_port, 8080);
}

TEST_F(ConfigTest, IgnoreComments) {
    std::string content = R"(
# This is a comment
symbol = "BTCUSDT"
# Another comment
mock_mode = true
)";
    createTestConfigFile(content);
    
    Config config = Config::loadFromFile(test_config_file_);
    
    EXPECT_EQ(config.getSymbol(), "BTCUSDT");
    EXPECT_TRUE(config.useMockMode());
}

TEST_F(ConfigTest, HandleQuotedValues) {
    std::string content = R"(
symbol = "BTCUSDT"
grpc.host = "0.0.0.0"
)";
    createTestConfigFile(content);
    
    Config config = Config::loadFromFile(test_config_file_);
    
    EXPECT_EQ(config.getSymbol(), "BTCUSDT");
    EXPECT_EQ(config.getGrpcConfig().host, "0.0.0.0");
}

TEST_F(ConfigTest, FileNotFound) {
    EXPECT_THROW(Config::loadFromFile("/nonexistent/path/config.conf"), ConfigException);
}

// ============================================================================
// Validation Tests
// ============================================================================

TEST_F(ConfigTest, ValidateEmptySymbol) {
    Config config = Config::createDefault();
    config.setSymbol("");
    
    EXPECT_THROW(config.validate(), ConfigException);
}

TEST_F(ConfigTest, ValidateNoExchangesInLiveMode) {
    Config config = Config::createDefault();
    config.setMockMode(false);
    
    // Remove all exchanges
    while (!config.getExchanges().empty()) {
        Config temp;
        config = temp;
        break;
    }
    
    // Create config with no exchanges
    Config empty_config;
    empty_config.setSymbol("BTCUSDT");
    empty_config.setMockMode(false);
    
    EXPECT_THROW(empty_config.validate(), ConfigException);
}

TEST_F(ConfigTest, ValidateSmallQueueCapacity) {
    Config config = Config::createDefault();
    QueueConfig queue_config;
    queue_config.capacity = 8;  // Too small
    config.setQueueConfig(queue_config);
    
    EXPECT_THROW(config.validate(), ConfigException);
}

TEST_F(ConfigTest, ValidateInvalidGrpcPort) {
    Config config = Config::createDefault();
    
    // Port too low
    GrpcConfig grpc_config = config.getGrpcConfig();
    grpc_config.port = 0;
    config.setGrpcConfig(grpc_config);
    EXPECT_THROW(config.validate(), ConfigException);
    
    // Port too high
    grpc_config.port = 70000;
    config.setGrpcConfig(grpc_config);
    EXPECT_THROW(config.validate(), ConfigException);
}

TEST_F(ConfigTest, ValidateZeroPollInterval) {
    Config config = Config::createDefault();
    AggregatorThreadConfig agg_config = config.getAggregatorConfig();
    agg_config.poll_interval_us = 0;
    config.setAggregatorConfig(agg_config);
    
    EXPECT_THROW(config.validate(), ConfigException);
}

// ============================================================================
// Save Configuration Tests
// ============================================================================

TEST_F(ConfigTest, SaveAndReload) {
    Config original = Config::createDefault();
    original.setSymbol("BTCUSDT");
    original.setMockMode(true);
    
    // Save to file
    original.saveToFile(test_config_file_);
    
    // Load from file
    Config loaded = Config::loadFromFile(test_config_file_);
    
    EXPECT_EQ(loaded.getSymbol(), original.getSymbol());
    EXPECT_EQ(loaded.useMockMode(), original.useMockMode());
}

TEST_F(ConfigTest, SaveWithCustomValues) {
    Config config = Config::createDefault();
    config.setSymbol("ETHUSDT");
    config.setMockMode(true);
    
    GrpcConfig grpc;
    grpc.host = "localhost";
    grpc.port = 9999;
    config.setGrpcConfig(grpc);
    
    config.saveToFile(test_config_file_);
    
    Config loaded = Config::loadFromFile(test_config_file_);
    
    EXPECT_EQ(loaded.getSymbol(), "ETHUSDT");
    EXPECT_TRUE(loaded.useMockMode());
    EXPECT_EQ(loaded.getGrpcConfig().host, "localhost");
    EXPECT_EQ(loaded.getGrpcConfig().port, 9999);
}

// ============================================================================
// Edge Case Tests
// ============================================================================

TEST_F(ConfigTest, BooleanParsing) {
    std::string content = R"(
symbol = "BTCUSDT"
mock_mode = true
exchange.Test.enabled = false
log.enable_timestamps = 1
monitoring.enabled = yes
)";
    createTestConfigFile(content);
    
    Config config = Config::loadFromFile(test_config_file_);
    
    EXPECT_TRUE(config.useMockMode());
    EXPECT_TRUE(config.getLogConfig().enable_timestamps);
}

TEST_F(ConfigTest, WhitespaceHandling) {
    std::string content = R"(
   symbol   =   "BTCUSDT"   
mock_mode=true
   grpc.port   =   50051
)";
    createTestConfigFile(content);
    
    Config config = Config::loadFromFile(test_config_file_);
    
    EXPECT_EQ(config.getSymbol(), "BTCUSDT");
    EXPECT_TRUE(config.useMockMode());
    EXPECT_EQ(config.getGrpcConfig().port, 50051);
}

TEST_F(ConfigTest, EmptyLines) {
    std::string content = R"(
symbol = "BTCUSDT"


mock_mode = true

)";
    createTestConfigFile(content);
    
    Config config = Config::loadFromFile(test_config_file_);
    
    EXPECT_EQ(config.getSymbol(), "BTCUSDT");
    EXPECT_TRUE(config.useMockMode());
}

// ============================================================================
// Setter Tests
// ============================================================================

TEST_F(ConfigTest, AddExchange) {
    Config config = Config::createDefault();
    
    ExchangeConfig new_exchange;
    new_exchange.name = "TestExchange";
    new_exchange.url = "wss://test.com";
    new_exchange.enabled = true;
    
    config.addExchange(new_exchange);
    
    auto exchanges = config.getExchanges();
    EXPECT_EQ(exchanges.size(), 4);  // 3 default + 1 new
    EXPECT_EQ(exchanges[3].name, "TestExchange");
}

TEST_F(ConfigTest, ModifyConfigurations) {
    Config config = Config::createDefault();
    
    // Modify queue config
    QueueConfig queue_config;
    queue_config.capacity = 2048;
    config.setQueueConfig(queue_config);
    EXPECT_EQ(config.getQueueConfig().capacity, 2048);
    
    // Modify aggregator config
    AggregatorThreadConfig agg_config;
    agg_config.poll_interval_us = 50;
    config.setAggregatorConfig(agg_config);
    EXPECT_EQ(config.getAggregatorConfig().poll_interval_us, 50);
    
    // Modify gRPC config
    GrpcConfig grpc_config;
    grpc_config.port = 8888;
    config.setGrpcConfig(grpc_config);
    EXPECT_EQ(config.getGrpcConfig().port, 8888);
}
