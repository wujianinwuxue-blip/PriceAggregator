// Logger.h
// Generic logging wrapper using spdlog
// Provides a centralized logging interface for the entire application

#ifndef AGGREGATOR_LOGGER_H
#define AGGREGATOR_LOGGER_H

#include <spdlog/spdlog.h>
#include <spdlog/sinks/stdout_color_sinks.h>
#include <spdlog/sinks/rotating_file_sink.h>
#include <memory>
#include <string>
#include <atomic>
#include <mutex>

namespace aggregator {

// Logger wrapper class
class Logger {
public:
    // Initialize the logger with optional file logging
    static void init(
        const std::string& logger_name = "aggregator",
        spdlog::level::level_enum level = spdlog::level::info,
        bool enable_file_logging = false,
        const std::string& log_file = "logs/aggregator.log",
        size_t max_file_size = 1048576 * 5,  // 5MB
        size_t max_files = 3
    );

    // Get the logger instance
    static std::shared_ptr<spdlog::logger>& getInstance();

    // Set log level
    static void setLevel(spdlog::level::level_enum level);

    // Parse log level from string
    static spdlog::level::level_enum parseLevel(const std::string& level_str);

    // Shutdown the logger
    static void shutdown();

private:
    static std::shared_ptr<spdlog::logger> logger_;
    static std::atomic<bool> initialized_;
    static std::mutex init_mutex_;  // Protects initialization
};

// Convenience macros for logging
#define LOG_TRACE(...)    aggregator::Logger::getInstance()->trace(__VA_ARGS__)
#define LOG_DEBUG(...)    aggregator::Logger::getInstance()->debug(__VA_ARGS__)
#define LOG_INFO(...)     aggregator::Logger::getInstance()->info(__VA_ARGS__)
#define LOG_WARN(...)     aggregator::Logger::getInstance()->warn(__VA_ARGS__)
#define LOG_ERROR(...)    aggregator::Logger::getInstance()->error(__VA_ARGS__)
#define LOG_CRITICAL(...) aggregator::Logger::getInstance()->critical(__VA_ARGS__)

} // namespace aggregator

#endif // AGGREGATOR_LOGGER_H
