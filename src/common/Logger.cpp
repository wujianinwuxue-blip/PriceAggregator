// Logger.cpp
// Implementation of generic logging wrapper using spdlog

#include "Logger.h"
#include <spdlog/sinks/stdout_color_sinks.h>
#include <spdlog/sinks/rotating_file_sink.h>
#include <algorithm>
#include <cctype>

namespace aggregator {

std::shared_ptr<spdlog::logger> Logger::logger_ = nullptr;
std::atomic<bool> Logger::initialized_{false};
std::mutex Logger::init_mutex_;

void Logger::init(
    const std::string& logger_name,
    spdlog::level::level_enum level,
    bool enable_file_logging,
    const std::string& log_file,
    size_t max_file_size,
    size_t max_files
) {
    // Double-checked locking for thread-safe initialization
    if (initialized_.load(std::memory_order_acquire)) {
        return;
    }
    
    std::lock_guard<std::mutex> lock(init_mutex_);
    
    // Check again after acquiring lock
    if (initialized_.load(std::memory_order_relaxed)) {
        return;
    }

    try {
        std::vector<spdlog::sink_ptr> sinks;

        // Console sink with colors
        auto console_sink = std::make_shared<spdlog::sinks::stdout_color_sink_mt>();
        console_sink->set_level(level);
        sinks.push_back(console_sink);

        // Optional file sink
        if (enable_file_logging) {
            auto file_sink = std::make_shared<spdlog::sinks::rotating_file_sink_mt>(
                log_file, max_file_size, max_files);
            file_sink->set_level(level);
            sinks.push_back(file_sink);
        }

        // Create logger with multiple sinks
        logger_ = std::make_shared<spdlog::logger>(logger_name, sinks.begin(), sinks.end());
        logger_->set_level(level);
        
        // Set pattern: [timestamp] [level] [thread] message
        logger_->set_pattern("[%Y-%m-%d %H:%M:%S.%e] [%^%l%$] [%P] [%t] %v");

        // Register as default logger
        spdlog::register_logger(logger_);
        spdlog::set_default_logger(logger_);

        // Mark as initialized (release ordering ensures visibility)
        initialized_.store(true, std::memory_order_release);
        
        logger_->info("Logger initialized: {}", logger_name);
    } catch (const spdlog::spdlog_ex& ex) {
        // Fallback to basic console logger if initialization fails
        logger_ = spdlog::stdout_color_mt(logger_name);
        logger_->error("Logger initialization failed: {}", ex.what());
        initialized_.store(true, std::memory_order_release);
    }
}

std::shared_ptr<spdlog::logger>& Logger::getInstance() {
    // Thread-safe lazy initialization with double-checked locking
    if (!initialized_.load(std::memory_order_acquire)) {
        // Initialize with defaults if not already initialized
        init();
    }
    return logger_;
}

void Logger::setLevel(spdlog::level::level_enum level) {
    if (logger_) {
        logger_->set_level(level);
        
        // IMPORTANT: Also set level on all sinks
        // Both the logger and sinks have levels, and the most restrictive one wins
        for (auto& sink : logger_->sinks()) {
            sink->set_level(level);
        }
        
        logger_->info("Log level changed to: {}", spdlog::level::to_string_view(level));
    }
}

spdlog::level::level_enum Logger::parseLevel(const std::string& level_str) {
    std::string lower = level_str;
    std::transform(lower.begin(), lower.end(), lower.begin(),
                   [](unsigned char c) { return std::tolower(c); });

    if (lower == "trace") return spdlog::level::trace;
    if (lower == "debug") return spdlog::level::debug;
    if (lower == "info") return spdlog::level::info;
    if (lower == "warn" || lower == "warning") return spdlog::level::warn;
    if (lower == "err" || lower == "error") return spdlog::level::err;
    if (lower == "critical") return spdlog::level::critical;
    if (lower == "off") return spdlog::level::off;

    // Default to info if parsing fails
    return spdlog::level::info;
}

void Logger::shutdown() {
    std::lock_guard<std::mutex> lock(init_mutex_);
    
    if (logger_) {
        logger_->info("Logger shutting down");
        logger_->flush();
        spdlog::shutdown();
        initialized_.store(false, std::memory_order_release);
    }
}

} // namespace aggregator
