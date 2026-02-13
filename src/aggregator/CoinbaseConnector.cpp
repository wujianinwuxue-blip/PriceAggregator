#include "CoinbaseConnector.h"
#include "../common/Logger.h"
#include "../common/SPSCQueueCluster.h"
#include <sstream>
#include <algorithm>
#include <thread>
#include <chrono>

namespace aggregator {

// Callback mode constructor (legacy)
CoinbaseConnector::CoinbaseConnector()
    : ExchangeConnector("Coinbase"),
      running_(false) {
    url_ = "wss://advanced-trade-ws.coinbase.com";
    order_book_depth_ = 100;
    initializeClient();
}

// SPSC mode constructor (high-performance)
CoinbaseConnector::CoinbaseConnector(const std::string& exchange_name,
                                     const std::string& symbol,
                                     SPSCQueueCluster& queue_cluster,
                                     const std::string& url,
                                     int order_book_depth)
    : ExchangeConnector(exchange_name, &queue_cluster, symbol, url, order_book_depth),
      running_(false) {
    
    // Convert symbol format from BTCUSDT to BTC-USD for Coinbase
    // Coinbase uses hyphenated format (BTC-USD, ETH-USD, etc.)
    if (symbol_.find("-") == std::string::npos && symbol_.length() >= 6) {
        // Assume format is like BTCUSDT -> BTC-USDT or ETHUSDT -> ETH-USDT
        // Common pairs: BTC, ETH, etc. (3-4 chars) + USDT/USD (3-4 chars)
        std::string base = symbol_.substr(0, 3);  // First 3 chars (BTC, ETH, etc.)
        std::string quote = symbol_.substr(3);     // Rest (USDT, USD, etc.)
        
        // Remove 'T' from USDT for Coinbase (they use USD not USDT)
        if (quote == "USDT") {
            quote = "USD";
        }
        
        symbol_ = base + "-" + quote;
        LOG_INFO("[{}] Converted symbol to Coinbase format: {}", exchange_name_, symbol_);
    }
    
    LOG_INFO("[{}] Initialized with URL: {}, depth: {}", exchange_name_, url_, order_book_depth_);
    initializeClient();
}

void CoinbaseConnector::initializeClient() {
    client_.clear_access_channels(websocketpp::log::alevel::all);
    client_.clear_error_channels(websocketpp::log::elevel::all);
    client_.init_asio();
    client_.start_perpetual();
    
    // Set TLS init handler
    client_.set_tls_init_handler([](websocketpp::connection_hdl) {
        auto ctx = websocketpp::lib::make_shared<boost::asio::ssl::context>(
            boost::asio::ssl::context::tlsv12_client);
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
}

CoinbaseConnector::~CoinbaseConnector() {
    stop();
}

void CoinbaseConnector::start() {
    if (running_.load()) {
        LOG_WARN("[{}] Already running", exchange_name_);
        return;
    }
    
    running_.store(true);
    should_stop_ = false;
    
    ws_thread_ = std::thread(&CoinbaseConnector::run, this);
    LOG_INFO("[{}] Started", exchange_name_);
}

void CoinbaseConnector::stop() {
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

void CoinbaseConnector::run() {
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

void CoinbaseConnector::onOpen(ConnectionHdl hdl) {
    LOG_INFO("[{}] WebSocket connected", exchange_name_);
    is_connected_ = true;
    connection_hdl_ = hdl;
    sendSubscription();
}

void CoinbaseConnector::onClose(ConnectionHdl hdl) {
    LOG_INFO("[{}] WebSocket closed", exchange_name_);
    is_connected_ = false;
}

void CoinbaseConnector::onFail(ConnectionHdl hdl) {
    auto con = client_.get_con_from_hdl(hdl);
    LOG_ERROR("[{}] WebSocket connection failed: {} ({})", 
              exchange_name_,
              con->get_ec().message(),
              con->get_response_code());
    is_connected_ = false;
}

void CoinbaseConnector::onMessage(ConnectionHdl hdl, WebSocketClient::message_ptr msg) {
    try {
        const std::string& payload = msg->get_payload();            
        
        Json::CharReaderBuilder builder;
        Json::Value root;
        std::string errs;
        std::istringstream stream(payload);
        
        if (!Json::parseFromStream(builder, stream, &root, &errs)) {
            LOG_ERROR("[{}] JSON parse error: {}", exchange_name_, errs);
            return;
        }
        
        // Handle Advanced Trade API level2/l2_data channel messages
        if (root.isMember("channel") && 
            (root["channel"].asString() == "level2" || root["channel"].asString() == "l2_data")) {
            if (root.isMember("events")) {
                for (const auto& event : root["events"]) {
                    std::string type = event["type"].asString();
                    if (type == "snapshot") {
                        parseLevel2Snapshot(event);
                    } else if (type == "update") {
                        parseLevel2Update(event);
                    }
                }
            }
        }
        // Handle errors
        else if (root.isMember("type") && root["type"].asString() == "error") {
            LOG_ERROR("[{}] error: {} | reason: {} | full msg: {}", 
                     exchange_name_,
                     root.get("message", "").asString(),
                     root.get("reason", "").asString(),
                     payload);
        }
        // Handle subscriptions
        else if (root.isMember("type") && root["type"].asString() == "subscriptions") {
            LOG_INFO("[{}] Subscription confirmed", exchange_name_);
        }
        // Ignore heartbeats
        else if (root.isMember("type") && root["type"].asString() == "heartbeat") {
            return;
        }
        
    } catch (const Json::Exception& e) {
        LOG_ERROR("[{}] JSON exception: {}", exchange_name_, e.what());
    } catch (const std::exception& e) {
        LOG_ERROR("[{}] Exception in onMessage: {}", exchange_name_, e.what());
    }
}

void CoinbaseConnector::parseLevel2Snapshot(const Json::Value& event) {
    try {
        if (!event.isMember("updates")) {
            return;
        }
        
        bid_cache_.clear();
        ask_cache_.clear();
        
        for (const auto& update : event["updates"]) {
            std::string side = update["side"].asString();
            double price = std::stod(update["price_level"].asString());
            double quantity = std::stod(update["new_quantity"].asString());
            
            if (side == "bid") {
                if (quantity > 0) {
                    bid_cache_[price] = quantity;
                }
            } else if (side == "offer") {
                if (quantity > 0) {
                    ask_cache_[price] = quantity;
                }
            }
        }
        
        LOG_INFO("[{}] snapshot: {} bids, {} asks", 
                 exchange_name_, bid_cache_.size(), ask_cache_.size());
        
        // Send full order book to aggregator
        notifyFullOrderBook();
        
    } catch (const std::exception& e) {
        LOG_ERROR("[{}] Exception in parseLevel2Snapshot: {}", exchange_name_, e.what());
    }
}

void CoinbaseConnector::parseLevel2Update(const Json::Value& event) {
    try {
        if (!event.isMember("updates")) {
            return;
        }
        
        for (const auto& update : event["updates"]) {
            std::string side = update["side"].asString();
            double price = std::stod(update["price_level"].asString());
            double quantity = std::stod(update["new_quantity"].asString());
            
            if (side == "bid") {
                if (quantity == 0.0) {
                    bid_cache_.erase(price);
                } else {
                    bid_cache_[price] = quantity;
                }
            } else if (side == "offer") {
                if (quantity == 0.0) {
                    ask_cache_.erase(price);
                } else {
                    ask_cache_[price] = quantity;
                }
            }
        }
        
        // Send full order book after processing updates
        notifyFullOrderBook();
        
    } catch (const std::exception& e) {
        LOG_ERROR("[{}] Exception in parseLevel2Update: {}", exchange_name_, e.what());
    }
}

void CoinbaseConnector::parseSnapshot(const Json::Value& root) {
    try {
        // Exchange API snapshot format
        if (!root.isMember("bids") || !root.isMember("asks")) {
            LOG_ERROR("[{}] Snapshot missing bids or asks", exchange_name_);
            return;
        }
        
        bid_cache_.clear();
        ask_cache_.clear();
        
        // Parse bids: [[price, size], ...]
        const Json::Value& bids = root["bids"];
        for (const auto& bid : bids) {
            if (bid.isArray() && bid.size() >= 2) {
                double price = std::stod(bid[0].asString());
                double size = std::stod(bid[1].asString());
                if (size > 0) {
                    bid_cache_[price] = size;
                }
            }
        }
        
        // Parse asks: [[price, size], ...]
        const Json::Value& asks = root["asks"];
        for (const auto& ask : asks) {
            if (ask.isArray() && ask.size() >= 2) {
                double price = std::stod(ask[0].asString());
                double size = std::stod(ask[1].asString());
                if (size > 0) {
                    ask_cache_[price] = size;
                }
            }
        }
        
        LOG_INFO("[{}] snapshot: {} bids, {} asks", 
                 exchange_name_, bid_cache_.size(), ask_cache_.size());
        
        // Send full order book to aggregator
        notifyFullOrderBook();
        
    } catch (const std::exception& e) {
        LOG_ERROR("[{}] Exception in parseSnapshot: {}", exchange_name_, e.what());
    }
}

void CoinbaseConnector::parseL2Update(const Json::Value& root) {
    try {
        // Exchange API l2update format: {"type":"l2update","product_id":"BTC-USD","changes":[["buy/sell","price","size"],...]}
        if (!root.isMember("changes")) {
            return;
        }
        
        const Json::Value& changes = root["changes"];
        for (const auto& change : changes) {
            if (change.isArray() && change.size() >= 3) {
                std::string side = change[0].asString();
                double price = std::stod(change[1].asString());
                double size = std::stod(change[2].asString());
                
                if (side == "buy") {
                    if (size == 0.0) {
                        bid_cache_.erase(price);
                    } else {
                        bid_cache_[price] = size;
                    }
                } else if (side == "sell") {
                    if (size == 0.0) {
                        ask_cache_.erase(price);
                    } else {
                        ask_cache_[price] = size;
                    }
                }
            }
        }
        
        // Send full order book after processing updates
        notifyFullOrderBook();
        
    } catch (const std::exception& e) {
        LOG_ERROR("[{}] Exception in parseL2Update: {}", exchange_name_, e.what());
    }
}

void CoinbaseConnector::sendSubscription() {
    try {
        // Advanced Trade API subscription format (no auth required for public channels)
        Json::Value subscribe;
        subscribe["type"] = "subscribe";
        subscribe["product_ids"].append(symbol_);
        subscribe["channel"] = "level2";  // Public channel - no authentication required
        
        Json::StreamWriterBuilder writer;
        std::string message = Json::writeString(writer, subscribe);
        
        websocketpp::lib::error_code ec;
        client_.send(connection_hdl_, message, websocketpp::frame::opcode::text, ec);
        
        if (ec) {
            LOG_ERROR("[{}] Send subscription failed: {}", exchange_name_, ec.message());
        } else {
            LOG_INFO("[{}] Sent subscription for {} (level2 - public)", exchange_name_, symbol_);
        }
        
    } catch (const std::exception& e) {
        LOG_ERROR("[{}] Exception in sendSubscription: {}", exchange_name_, e.what());
    }
}

void CoinbaseConnector::notifyFullOrderBook() {
    if (!use_spsc_mode_ || !queue_cluster_) {
        return;
    }
    
    auto now = std::chrono::system_clock::now();
    auto timestamp = std::chrono::duration_cast<std::chrono::milliseconds>(
        now.time_since_epoch()).count();
    
    // Convert cached bids (highest to lowest), limit to order_book_depth_
    std::vector<Order> bid_orders;
    bid_orders.reserve(std::min((size_t)order_book_depth_, bid_cache_.size()));
    int bid_count = 0;
    for (auto it = bid_cache_.rbegin(); it != bid_cache_.rend() && bid_count < order_book_depth_; ++it, ++bid_count) {
        if (it->second > 0) {
            bid_orders.emplace_back(it->first, it->second, timestamp);
        }
    }
    
    // Convert cached asks (lowest to highest), limit to order_book_depth_
    std::vector<Order> ask_orders;
    ask_orders.reserve(std::min((size_t)order_book_depth_, ask_cache_.size()));
    int ask_count = 0;
    for (auto it = ask_cache_.begin(); it != ask_cache_.end() && ask_count < order_book_depth_; ++it, ++ask_count) {
        if (it->second > 0) {
            ask_orders.emplace_back(it->first, it->second, timestamp);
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

void CoinbaseConnector::notifyBidUpdate(double price, double quantity) {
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

void CoinbaseConnector::notifyAskUpdate(double price, double quantity) {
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
