// main.cpp
// Main entry point for SPSC Queue Cluster-based Aggregator Service
// High-performance architecture using lock-free SPSC queues

#include "AggregatorService.h"
#include "../common/Config.h"
#include "../common/Logger.h"
#include <grpcpp/grpcpp.h>
#include <iostream>
#include <memory>
#include <atomic>
#include <signal.h>
#include <cstdlib>

std::unique_ptr<grpc::Server> server;
std::unique_ptr<aggregator::AggregatorServiceImpl> service;

// Signal-safe flag for shutdown request
std::atomic<bool> shutdown_requested{false};

void signalHandler(int signal) {
    // Signal handlers must be async-signal-safe
    // Only set an atomic flag; actual shutdown happens in main thread
    shutdown_requested.store(true, std::memory_order_release);
}

void printUsage(const char* program_name) {
    std::cout << "Usage: " << program_name << " --config=FILE [OPTIONS]\n\n"
              << "Required:\n"
              << "  --config=FILE     Configuration file (required)\n\n"
              << "Options:\n"
              << "  --help            Show this help message\n\n"
              << "Available Configuration Files:\n"
              << "  config/aggregator.conf       - Production (live exchanges)\n"
              << "  config/aggregator_mock.conf  - Development (mock data)\n\n"
              << "Environment Variables (override config file):\n"
              << "  MOCK_MODE         Enable mock mode (true/false/1/0)\n"
              << "  USE_MOCK_DATA     Alternative mock mode flag\n"
              << "  GRPC_PORT         Override gRPC server port\n"
              << "  LOG_LEVEL         Set log level (TRACE/DEBUG/INFO/WARNING/ERROR)\n"
              << "  SYMBOL            Override trading symbol\n\n"
              << "Examples:\n"
              << "  " << program_name << " --config=config/aggregator.conf\n"
              << "  " << program_name << " --config=config/aggregator_mock.conf\n"
              << "  MOCK_MODE=1 " << program_name << " --config=config/aggregator.conf\n"
              << "  GRPC_PORT=8888 " << program_name << " --config=config/aggregator_mock.conf\n"
              << std::endl;
}

int main(int argc, char** argv) {
    // Set up signal handlers
    signal(SIGINT, signalHandler);
    signal(SIGTERM, signalHandler);
    
    // Parse command line arguments
    std::string config_file;
    for (int i = 1; i < argc; i++) {
        std::string arg(argv[i]);
        if (arg == "--help" || arg == "-h") {
            printUsage(argv[0]);
            return 0;
        } else if (arg.find("--config=") == 0) {
            config_file = arg.substr(9);
        } else {
            std::cerr << "Unknown option: " << arg << std::endl;
            printUsage(argv[0]);
            return 1;
        }
    }
    
    // Configuration file is required
    if (config_file.empty()) {
        std::cerr << "Error: Configuration file is required\n" << std::endl;
        printUsage(argv[0]);
        return 1;
    }
    
    // Initialize logger early (before loading config)
    // Enable file logging: logs/aggregator.log with 10MB max size, 5 files rotation
    aggregator::Logger::init("aggregator", spdlog::level::info, true, "logs/aggregator.log", 1048576 * 10, 5);
    
    // Load configuration
    aggregator::Config app_config;
    try {
        LOG_INFO("Loading configuration from: {}", config_file);
        app_config = aggregator::Config::loadFromFile(config_file);
        
        // Apply environment variable overrides (always check these)
        if (const char* mock_mode = std::getenv("MOCK_MODE")) {
            std::string value(mock_mode);
            std::transform(value.begin(), value.end(), value.begin(), ::tolower);
            app_config.setMockMode(value == "true" || value == "1" || value == "yes");
            LOG_INFO("Mock mode overridden by MOCK_MODE environment variable");
        }
        if (const char* use_mock = std::getenv("USE_MOCK_DATA")) {
            std::string value(use_mock);
            std::transform(value.begin(), value.end(), value.begin(), ::tolower);
            app_config.setMockMode(value == "true" || value == "1" || value == "yes");
            LOG_INFO("Mock mode overridden by USE_MOCK_DATA environment variable");
        }
        if (const char* grpc_port = std::getenv("GRPC_PORT")) {
            auto grpc_config = app_config.getGrpcConfig();
            grpc_config.port = std::stoi(grpc_port);
            app_config.setGrpcConfig(grpc_config);
            LOG_INFO("gRPC port overridden by GRPC_PORT environment variable");
        }
        if (const char* symbol = std::getenv("SYMBOL")) {
            app_config.setSymbol(symbol);
            LOG_INFO("Symbol overridden by SYMBOL environment variable");
        }
        
        // Apply log level from config file first
        auto config_log_level = app_config.getLogConfig().level;
        spdlog::level::level_enum spdlog_level;
        switch (config_log_level) {
            case aggregator::LogConfig::Level::TRACE:
                spdlog_level = spdlog::level::trace;
                break;
            case aggregator::LogConfig::Level::DEBUG:
                spdlog_level = spdlog::level::debug;
                break;
            case aggregator::LogConfig::Level::INFO:
                spdlog_level = spdlog::level::info;
                break;
            case aggregator::LogConfig::Level::WARNING:
                spdlog_level = spdlog::level::warn;
                break;
            case aggregator::LogConfig::Level::ERROR:
                spdlog_level = spdlog::level::err;
                break;
            case aggregator::LogConfig::Level::FATAL:
                spdlog_level = spdlog::level::critical;
                break;
            default:
                spdlog_level = spdlog::level::info;
        }
        aggregator::Logger::setLevel(spdlog_level);
        LOG_INFO("Log level set from config: {}", spdlog::level::to_string_view(spdlog_level));
        
        // Check for LOG_LEVEL environment variable (overrides config file)
        if (const char* log_level = std::getenv("LOG_LEVEL")) {
            auto level = aggregator::Logger::parseLevel(log_level);
            aggregator::Logger::setLevel(level);
            LOG_INFO("Log level overridden by environment variable");
        }
        
        // Validate configuration
        app_config.validate();
    } catch (const aggregator::ConfigException& e) {
        LOG_ERROR("Configuration error: {}", e.what());
        return 1;
    } catch (const std::exception& e) {
        LOG_ERROR("Error loading configuration: {}", e.what());
        return 1;
    }
    
    // Convert to service config
    aggregator::SPSCAggregatorConfig service_config;
    service_config.symbol = app_config.getSymbol();
    service_config.queue_capacity = app_config.getQueueConfig().capacity;
    service_config.use_mock_data = app_config.useMockMode();
    service_config.exchanges = app_config.getExchanges();
    
    // Convert AggregatorThreadConfig to AggregatorConfig
    auto agg_cfg = app_config.getAggregatorConfig();
    service_config.aggregator_config.poll_interval_us = agg_cfg.poll_interval_us;
    service_config.aggregator_config.enable_cpu_binding = agg_cfg.enable_cpu_binding;
    service_config.aggregator_config.cpu_core = agg_cfg.cpu_core;
    service_config.aggregator_config.enable_statistics = agg_cfg.enable_statistics;
    service_config.aggregator_config.stats_interval_ms = agg_cfg.stats_interval_ms;
    
    // Build server address
    std::string server_address = app_config.getGrpcConfig().host + ":" + 
                                 std::to_string(app_config.getGrpcConfig().port);
    
    // Print configuration
    LOG_INFO("");
    LOG_INFO("========================================");
    LOG_INFO("SPSC Queue Cluster Aggregator Service");
    LOG_INFO("High-Performance Lock-Free Architecture");
    LOG_INFO("========================================");
    LOG_INFO("Configuration:");
    LOG_INFO("  Symbol: {}", service_config.symbol);
    LOG_INFO("  Mock Mode: {}", service_config.use_mock_data ? "Enabled" : "Disabled");
    LOG_INFO("  Exchanges: {}", service_config.exchanges.size());
    for (const auto& ex : service_config.exchanges) {
        LOG_INFO("    - {} ({})", ex.name, ex.enabled ? "enabled" : "disabled");
    }
    LOG_INFO("  Queue Capacity: {}", service_config.queue_capacity);
    LOG_INFO("  Poll Interval: {} us", service_config.aggregator_config.poll_interval_us);
    LOG_INFO("  CPU Binding: {}", service_config.aggregator_config.enable_cpu_binding ? "Enabled" : "Disabled");
    LOG_INFO("  Statistics: {}", service_config.aggregator_config.enable_statistics ? "Enabled" : "Disabled");
    LOG_INFO("  gRPC Server: {}", server_address);
    LOG_INFO("========================================");
    LOG_INFO("");
    
    // Create and start the SPSC aggregator service
    service = std::make_unique<aggregator::AggregatorServiceImpl>(service_config);
    service->start();
    
    // Give connectors time to establish connections
    LOG_INFO("Waiting for connectors to initialize...");
    std::this_thread::sleep_for(std::chrono::seconds(2));
    
    // Build gRPC server
    grpc::ServerBuilder builder;
    builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
    builder.RegisterService(service.get());
    
    server = builder.BuildAndStart();
    LOG_INFO("========================================");
    LOG_INFO("gRPC Server listening on {}", server_address);
    LOG_INFO("SPSC Aggregator fully operational");
    LOG_INFO("Press Ctrl+C to stop");
    LOG_INFO("========================================");
    
    // Wait for shutdown signal in a loop (allows signal-safe shutdown)
    while (!shutdown_requested.load(std::memory_order_acquire)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    
    // Perform shutdown in main thread context (signal-safe)
    LOG_INFO("\nShutting down aggregator service...");
    
    // Shutdown gRPC server first to stop accepting new requests
    if (server) {
        auto deadline = std::chrono::system_clock::now() + std::chrono::seconds(2);
        server->Shutdown(deadline);
        server->Wait();  // Block until server fully terminates
        LOG_INFO("gRPC server shutdown complete");
    }
    
    // Then stop the aggregator service
    if (service) {
        service->stop();
        LOG_INFO("Aggregator service stopped");
    }
    
    LOG_INFO("Server shutdown complete");
    return 0;
}
