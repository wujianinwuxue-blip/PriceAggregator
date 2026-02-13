#include "BinanceConnector.h"
#include "../common/Logger.h"
#include "../common/SPSCQueueCluster.h"
#include <sstream>
#include <algorithm>
#include <thread>
#include <chrono>

namespace aggregator {

// Callback mode constructor (legacy)
BinanceConnector::BinanceConnector()
    : ExchangeConnector("Binance"),
      running_(false) {
    url_ = "wss://stream.binance.com/ws/btcusdt@depth20@100ms";
    order_book_depth_ = 100;
    initializeClient();
}

// SPSC mode constructor (high-performance)
BinanceConnector::BinanceConnector(const std::string& exchange_name,
                                   const std::string& symbol,
                                   SPSCQueueCluster& queue_cluster,
                                   const std::string& url,
                                   int order_book_depth)
    : ExchangeConnector(exchange_name, &queue_cluster, symbol, url, order_book_depth),
      running_(false) {
    
    LOG_INFO("[{}] Initialized with URL: {}, depth: {}", exchange_name_, url_, order_book_depth_);
    initializeClient();
}

void BinanceConnector::initializeClient() {
    client_.clear_access_channels(websocketpp::log::alevel::all);
    client_.clear_error_channels(websocketpp::log::elevel::all);
    client_.init_asio();
    client_.start_perpetual();
    
    // Set TLS init handler (bypass verification for testing)
    client_.set_tls_init_handler([](websocketpp::connection_hdl) {
        auto ctx = std::make_shared<boost::asio::ssl::context>(boost::asio::ssl::context::tlsv12_client);
        ctx->set_verify_mode(boost::asio::ssl::verify_none);
        return ctx;
    });
    
    // Set message handler
    client_.set_message_handler([this](websocketpp::connection_hdl hdl, WebSocketClient::message_ptr msg) {
        this->onMessage(hdl, msg);
    });
    
    // Set open handler
    client_.set_open_handler([this](websocketpp::connection_hdl hdl) {
        this->onOpen(hdl);
    });
    
    // Set close handler
    client_.set_close_handler([this](websocketpp::connection_hdl hdl) {
        this->onClose(hdl);
    });
    
    // Set fail handler
    client_.set_fail_handler([this](websocketpp::connection_hdl hdl) {
        this->onFail(hdl);
    });
    
    // Set ping handler
    client_.set_ping_handler([this](websocketpp::connection_hdl hdl, std::string payload) {
        LOG_DEBUG("[{}] Received ping: {}", exchange_name_, payload);
        return true;
    });
    
    // Set pong handler
    client_.set_pong_handler([this](websocketpp::connection_hdl hdl, std::string payload) {
        LOG_DEBUG("[{}] Received pong: {}", exchange_name_, payload);
    });
}

BinanceConnector::~BinanceConnector() {
    stop();
}

void BinanceConnector::start() {
    if (running_.load()) {
        LOG_WARN("[{}] Already running", exchange_name_);
        return;
    }
    
    running_.store(true);
    should_stop_ = false;
    
    ws_thread_ = std::thread(&BinanceConnector::run, this);
    LOG_INFO("[{}] Started", exchange_name_);
}

void BinanceConnector::stop() {
    if (!running_.load()) {
        return;
    }
    
    LOG_INFO("[{}] Stopping...", exchange_name_);
    running_.store(false);
    should_stop_ = true;
    
    try {
        if (connection_hdl_.lock()) {
            websocketpp::lib::error_code ec;
            client_.close(connection_hdl_, websocketpp::close::status::normal, "Shutting down", ec);
            if (ec) {
                LOG_DEBUG("[{}] Close error: {}", exchange_name_, ec.message());
            }
        }
        
        client_.stop_perpetual();
        client_.stop();
        
    } catch (const std::exception& e) {
        LOG_DEBUG("[{}] Stop exception: {}", exchange_name_, e.what());
    }
    
    if (ws_thread_.joinable()) {
        ws_thread_.join();
    }
    
    ExchangeConnector::stop();
    LOG_INFO("[{}] Stopped", exchange_name_);
}

void BinanceConnector::run() {
    while (running_.load() && !should_stop_) {
        try {
            bid_cache_.clear();
            ask_cache_.clear();
            
            LOG_INFO("[{}] Connecting to {}", exchange_name_, url_);
            
            websocketpp::lib::error_code ec;
            auto con = client_.get_connection(url_, ec);
            
            if (ec) {
                LOG_ERROR("[{}] Connection creation failed: {}", exchange_name_, ec.message());
                std::this_thread::sleep_for(std::chrono::seconds(5));
                continue;
            }
            
            connection_hdl_ = con->get_handle();
            client_.connect(con);
            
            // Run the client (blocks until connection closes)
            client_.run();
            client_.reset();
            
            // Reinitialize for next connection attempt
            if (running_.load() && !should_stop_) {
                LOG_WARN("[{}] Connection closed, reconnecting in 5 seconds...", exchange_name_);
                std::this_thread::sleep_for(std::chrono::seconds(5));
                initializeClient();
            }
            
        } catch (const websocketpp::exception& e) {
            LOG_ERROR("[{}] WebSocket exception: {}", exchange_name_, e.what());
            if (running_.load() && !should_stop_) {
                std::this_thread::sleep_for(std::chrono::seconds(5));
                initializeClient();
            }
        } catch (const std::exception& e) {
            LOG_ERROR("[{}] Exception in run loop: {}", exchange_name_, e.what());
            if (running_.load() && !should_stop_) {
                std::this_thread::sleep_for(std::chrono::seconds(5));
            }
        }
    }
    
    LOG_INFO("[{}] Run loop exited", exchange_name_);
}

void BinanceConnector::onOpen(ConnectionHdl hdl) {
    LOG_INFO("[{}] WebSocket connected", exchange_name_);
    is_connected_ = true;
    connection_hdl_ = hdl;
    // Binance partial book depth stream doesn't require subscription
}

void BinanceConnector::onClose(ConnectionHdl hdl) {
    LOG_INFO("[{}] WebSocket closed", exchange_name_);
    is_connected_ = false;
}

void BinanceConnector::onFail(ConnectionHdl hdl) {
    auto con = client_.get_con_from_hdl(hdl);
    LOG_ERROR("[{}] WebSocket connection failed: {} ({})", 
              exchange_name_,
              con->get_ec().message(),
              con->get_response_code());
    is_connected_ = false;
}

void BinanceConnector::onMessage(ConnectionHdl hdl, WebSocketClient::message_ptr msg) {
    try {
        const std::string& payload = msg->get_payload();
        
        static std::atomic<int> msg_count{0};
        if (msg_count.fetch_add(1) == 0) {
            LOG_INFO("[{}] First message received: {}", exchange_name_, payload.substr(0, 300));
        }
        LOG_DEBUG("[{}] Raw message: {}", exchange_name_, payload);
        
        Json::CharReaderBuilder builder;
        Json::Value root;
        std::string errs;
        std::istringstream stream(payload);
        
        if (!Json::parseFromStream(builder, stream, &root, &errs)) {
            LOG_ERROR("[{}] JSON parse error: {}", exchange_name_, errs);
            return;
        }
        
        // Parse depth update
        parseDepthUpdate(root);
        
    } catch (const Json::Exception& e) {
        LOG_ERROR("[{}] JSON exception: {}", exchange_name_, e.what());
    } catch (const std::exception& e) {
        LOG_ERROR("[{}] Exception in onMessage: {}", exchange_name_, e.what());
    }
}

void BinanceConnector::parseDepthUpdate(const Json::Value& root) {
    try {
        // Binance partial book depth stream format
        if (!root.isMember("bids") || !root.isMember("asks")) {
            LOG_DEBUG("[{}] Missing bids or asks in message", exchange_name_);
            return;
        }
        
        bid_cache_.clear();
        ask_cache_.clear();
        
        // Log first update
        static bool logged_first = false;
        if (!logged_first && root.isMember("lastUpdateId")) {
            LOG_INFO("[{}] Receiving depth updates (lastUpdateId: {})", 
                     exchange_name_, root["lastUpdateId"].asInt64());
            logged_first = true;
        }
        
        // Parse bids - limit to order_book_depth_
        const Json::Value& bids = root["bids"];
        int bid_count = 0;
        for (const auto& bid : bids) {
            if (bid_count >= order_book_depth_) break;
            if (bid.isArray() && bid.size() >= 2) {
                double price = std::stod(bid[0].asString());
                double quantity = std::stod(bid[1].asString());
                
                if (quantity > 0) {
                    bid_cache_[price] = quantity;
                    bid_count++;
                }
            }
        }
        
        // Parse asks - limit to order_book_depth_
        const Json::Value& asks = root["asks"];
        int ask_count = 0;
        for (const auto& ask : asks) {
            if (ask_count >= order_book_depth_) break;
            if (ask.isArray() && ask.size() >= 2) {
                double price = std::stod(ask[0].asString());
                double quantity = std::stod(ask[1].asString());
                
                if (quantity > 0) {
                    ask_cache_[price] = quantity;
                    ask_count++;
                }
            }
        }
        
        // Notify aggregator with the complete snapshot
        notifyFullOrderBook();
        
    } catch (const std::exception& e) {
        LOG_ERROR("[{}] Exception in parseDepthUpdate: {}", exchange_name_, e.what());
    }
}

void BinanceConnector::notifyFullOrderBook() {
    if (!use_spsc_mode_ || !queue_cluster_) {
        return;
    }
    
    auto now = std::chrono::system_clock::now();
    auto timestamp = std::chrono::duration_cast<std::chrono::milliseconds>(
        now.time_since_epoch()).count();
    
    // Convert cached bids (highest to lowest)
    std::vector<Order> bid_orders;
    bid_orders.reserve(bid_cache_.size());
    for (auto it = bid_cache_.rbegin(); it != bid_cache_.rend(); ++it) {
        if (it->second > 0) {
            bid_orders.emplace_back(it->first, it->second, timestamp);
        }
    }
    
    // Convert cached asks (lowest to highest)
    std::vector<Order> ask_orders;
    ask_orders.reserve(ask_cache_.size());
    for (const auto& [price, quantity] : ask_cache_) {
        if (quantity > 0) {
            ask_orders.emplace_back(price, quantity, timestamp);
        }
    }
    
    // Send to queue
    bool success = queue_cluster_->emplaceFromExchange(
        exchange_name_,
        exchange_name_,
        symbol_,
        std::move(bid_orders),
        std::move(ask_orders),
        timestamp
    );
    
    if (!success) {
        static std::atomic<int> drop_count{0};
        if (drop_count.fetch_add(1) % 100 == 0) {
            LOG_WARN("[{}] Queue full, dropped {} updates", exchange_name_, drop_count.load());
        }
    }
}

void BinanceConnector::notifyBidUpdate(double price, double quantity) {
    if (!use_spsc_mode_ || !queue_cluster_) {
        return;
    }
    
    auto now = std::chrono::system_clock::now();
    auto timestamp = std::chrono::duration_cast<std::chrono::milliseconds>(
        now.time_since_epoch()).count();
    
    std::vector<Order> bid_orders;
    bid_orders.emplace_back(price, quantity, timestamp);
    
    std::vector<Order> ask_orders;  // Empty for single bid update
    
    queue_cluster_->emplaceFromExchange(
        exchange_name_,
        exchange_name_,
        symbol_,
        std::move(bid_orders),
        std::move(ask_orders),
        timestamp
    );
}

void BinanceConnector::notifyAskUpdate(double price, double quantity) {
    if (!use_spsc_mode_ || !queue_cluster_) {
        return;
    }
    
    auto now = std::chrono::system_clock::now();
    auto timestamp = std::chrono::duration_cast<std::chrono::milliseconds>(
        now.time_since_epoch()).count();
    
    std::vector<Order> bid_orders;  // Empty for single ask update
    
    std::vector<Order> ask_orders;
    ask_orders.emplace_back(price, quantity, timestamp);
    
    queue_cluster_->emplaceFromExchange(
        exchange_name_,
        exchange_name_,
        symbol_,
        std::move(bid_orders),
        std::move(ask_orders),
        timestamp
    );
}

} // namespace aggregator
