#include "KrakenConnector.h"
#include "../common/Logger.h"
#include "../common/SPSCQueueCluster.h"
#include <sstream>
#include <algorithm>
#include <thread>
#include <chrono>

namespace aggregator {

// Callback mode constructor (legacy)
KrakenConnector::KrakenConnector()
    : ExchangeConnector("Kraken"),
      running_(false) {
    url_ = "wss://ws.kraken.com";
    order_book_depth_ = 100;
    initializeClient();
}

// SPSC mode constructor (high-performance)
KrakenConnector::KrakenConnector(const std::string& exchange_name,
                                 const std::string& symbol,
                                 SPSCQueueCluster& queue_cluster,
                                 const std::string& url,
                                 int order_book_depth)
    : ExchangeConnector(exchange_name, &queue_cluster, symbol, url, order_book_depth),
      running_(false) {
    
    // Convert symbol format from BTCUSDT to BTC/USD for Kraken v2 API
    if (symbol_.find("/") == std::string::npos && symbol_.length() >= 6) {
        std::string base = symbol_.substr(0, 3);  // First 3 chars (BTC, ETH, etc.)
        std::string quote = symbol_.substr(3);     // Rest (USDT, USD, etc.)
        
        // Remove 'T' from USDT (Kraken uses USD not USDT)
        if (quote == "USDT") {
            quote = "USD";
        }
        
        symbol_ = base + "/" + quote;
        LOG_INFO("[{}] Converted symbol to Kraken format: {}", exchange_name_, symbol_);
    }
    
    LOG_INFO("[{}] Initialized with URL: {}, depth: {}", exchange_name_, url_, order_book_depth_);
    initializeClient();
}

void KrakenConnector::initializeClient() {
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

KrakenConnector::~KrakenConnector() {
    stop();
}

void KrakenConnector::start() {
    if (running_.load()) {
        LOG_WARN("[{}] Already running", exchange_name_);
        return;
    }
    
    running_.store(true);
    should_stop_ = false;
    
    ws_thread_ = std::thread(&KrakenConnector::run, this);
    LOG_INFO("[{}] Started", exchange_name_);
}

void KrakenConnector::stop() {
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

void KrakenConnector::run() {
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

void KrakenConnector::onOpen(ConnectionHdl hdl) {
    LOG_INFO("[{}] WebSocket connected", exchange_name_);
    is_connected_ = true;
    connection_hdl_ = hdl;
    sendSubscription();
}

void KrakenConnector::onClose(ConnectionHdl hdl) {
    LOG_INFO("[{}] WebSocket closed", exchange_name_);
    is_connected_ = false;
}

void KrakenConnector::onFail(ConnectionHdl hdl) {
    auto con = client_.get_con_from_hdl(hdl);
    LOG_ERROR("[{}] WebSocket connection failed: {} ({})", 
              exchange_name_,
              con->get_ec().message(),
              con->get_response_code());
    is_connected_ = false;
}

void KrakenConnector::onMessage(ConnectionHdl hdl, WebSocketClient::message_ptr msg) {
    try {
        const std::string& payload = msg->get_payload();
        LOG_DEBUG("[{}] Raw message: {}", exchange_name_, payload);
        
        Json::CharReaderBuilder builder;
        Json::Value root;
        std::string errs;
        std::istringstream stream(payload);
        
        if (!Json::parseFromStream(builder, stream, &root, &errs)) {
            LOG_ERROR("[{}] JSON parse error: {}", exchange_name_, errs);
            return;
        }
        
        // Handle WebSocket v2 subscription acknowledgements
        if (root.isMember("method")) {
            std::string method = root["method"].asString();
            if (method == "subscribe" && root.isMember("success")) {
                if (root["success"].asBool()) {
                    std::string symbol = root["result"].get("symbol", "").asString();
                    LOG_INFO("[{}] Subscription confirmed for {}", exchange_name_, symbol);
                } else {
                    LOG_ERROR("[{}] Subscription failed: {}", exchange_name_, 
                             root.get("error", "unknown error").asString());
                }
                return;
            }
        }
        
        // Handle v2 book channel messages
        if (root.isMember("channel") && root["channel"].asString() == "book") {
            if (root.isMember("type") && root.isMember("data")) {
                std::string type = root["type"].asString();
                const Json::Value& data_array = root["data"];
                
                if (data_array.isArray() && data_array.size() > 0) {
                    const Json::Value& book_data = data_array[0];
                    
                    if (type == "snapshot") {
                        parseV2Snapshot(book_data);
                    } else if (type == "update") {
                        parseV2Update(book_data);
                    }
                }
            }
        }
        
    } catch (const Json::Exception& e) {
        LOG_ERROR("[{}] JSON exception: {}", exchange_name_, e.what());
    } catch (const std::exception& e) {
        LOG_ERROR("[{}] Exception in onMessage: {}", exchange_name_, e.what());
    }
}

void KrakenConnector::parseOrderBookData(const Json::Value& data) {
    try {
        // Ensure we have an object
        if (!data.isObject()) {
            LOG_DEBUG("[{}] parseOrderBookData called with non-object, type={}", 
                     exchange_name_, data.type());
            return;
        }
        
        // Handle snapshot ("as" and "bs" keys)
        try {
            // Use safe member access
            bool has_as = (data.type() == Json::objectValue && data.isMember("as"));
            bool has_bs = (data.type() == Json::objectValue && data.isMember("bs"));
            
            if (has_as && has_bs) {
                bid_cache_.clear();
                ask_cache_.clear();
                
                // Parse asks
                const Json::Value& asks = data["as"];
                for (const auto& ask : asks) {
                    if (ask.isArray() && ask.size() >= 2) {
                        double price = std::stod(ask[0].asString());
                        double quantity = std::stod(ask[1].asString());
                        ask_cache_[price] = quantity;
                    }
                }
                
                // Parse bids
                const Json::Value& bids = data["bs"];
                for (const auto& bid : bids) {
                    if (bid.isArray() && bid.size() >= 2) {
                        double price = std::stod(bid[0].asString());
                        double quantity = std::stod(bid[1].asString());
                        bid_cache_[price] = quantity;
                    }
                }
                
                LOG_INFO("[{}] snapshot: {} bids, {} asks", 
                         exchange_name_, bid_cache_.size(), ask_cache_.size());
                
        // Send full order book to aggregator
        notifyFullOrderBook();
            }
        } catch (const Json::Exception& e) {
            LOG_ERROR("[{}] JSON exception in snapshot parsing: {}", exchange_name_, e.what());
            return;
        }
        
        // Handle incremental updates ("a" and "b" keys)
        // Double-check we still have an object before accessing members
        if (data.type() != Json::objectValue) {
            return;
        }
        
        try {
            bool has_updates = false;
            
            if (data.type() == Json::objectValue && data.isMember("a")) {
                const Json::Value& asks = data["a"];
                for (const auto& ask : asks) {
                    if (ask.isArray() && ask.size() >= 2) {
                        double price = std::stod(ask[0].asString());
                        double quantity = std::stod(ask[1].asString());
                        
                        if (quantity == 0.0) {
                            ask_cache_.erase(price);
                        } else {
                            ask_cache_[price] = quantity;
                        }
                        has_updates = true;
                    }
                }
            }
            
            if (data.type() == Json::objectValue && data.isMember("b")) {
                const Json::Value& bids = data["b"];
                for (const auto& bid : bids) {
                    if (bid.isArray() && bid.size() >= 2) {
                        double price = std::stod(bid[0].asString());
                        double quantity = std::stod(bid[1].asString());
                        
                        if (quantity == 0.0) {
                            bid_cache_.erase(price);
                        } else {
                            bid_cache_[price] = quantity;
                        }
                        has_updates = true;
                    }
                }
            }
            
            // Send full order book after processing updates
            if (has_updates) {
                notifyFullOrderBook();
            }
        } catch (const Json::Exception& e) {
            LOG_ERROR("[{}] JSON exception in incremental parsing: {}", exchange_name_, e.what());
            return;
        }
        
    } catch (const std::exception& e) {
        LOG_ERROR("[{}] Exception in parseOrderBookData: {}", exchange_name_, e.what());
    }
}

void KrakenConnector::parseV2Snapshot(const Json::Value& book_data) {
    try {
        if (!book_data.isMember("bids") || !book_data.isMember("asks")) {
            LOG_ERROR("[{}] V2 snapshot missing bids or asks", exchange_name_);
            return;
        }
        
        bid_cache_.clear();
        ask_cache_.clear();
        
        // Parse bids: [{"price": ..., "qty": ...}, ...]
        const Json::Value& bids = book_data["bids"];
        for (const auto& bid : bids) {
            if (bid.isObject() && bid.isMember("price") && bid.isMember("qty")) {
                double price = bid["price"].asDouble();
                double qty = bid["qty"].asDouble();
                if (qty > 0) {
                    bid_cache_[price] = qty;
                }
            }
        }
        
        // Parse asks: [{"price": ..., "qty": ...}, ...]
        const Json::Value& asks = book_data["asks"];
        for (const auto& ask : asks) {
            if (ask.isObject() && ask.isMember("price") && ask.isMember("qty")) {
                double price = ask["price"].asDouble();
                double qty = ask["qty"].asDouble();
                if (qty > 0) {
                    ask_cache_[price] = qty;
                }
            }
        }
        
        LOG_INFO("[{}] snapshot: {} bids, {} asks", 
                 exchange_name_, bid_cache_.size(), ask_cache_.size());
        
        // Send full order book to aggregator
        notifyFullOrderBook();
        
    } catch (const std::exception& e) {
        LOG_ERROR("[{}] Exception in parseV2Snapshot: {}", exchange_name_, e.what());
    }
}

void KrakenConnector::parseV2Update(const Json::Value& book_data) {
    try {
        bool has_updates = false;
        
        // Parse bids: [{"price": ..., "qty": ...}, ...]
        if (book_data.isMember("bids")) {
            const Json::Value& bids = book_data["bids"];
            for (const auto& bid : bids) {
                if (bid.isObject() && bid.isMember("price") && bid.isMember("qty")) {
                    double price = bid["price"].asDouble();
                    double qty = bid["qty"].asDouble();
                    
                    if (qty == 0.0) {
                        bid_cache_.erase(price);
                    } else {
                        bid_cache_[price] = qty;
                    }
                    has_updates = true;
                }
            }
        }
        
        // Parse asks: [{"price": ..., "qty": ...}, ...]
        if (book_data.isMember("asks")) {
            const Json::Value& asks = book_data["asks"];
            for (const auto& ask : asks) {
                if (ask.isObject() && ask.isMember("price") && ask.isMember("qty")) {
                    double price = ask["price"].asDouble();
                    double qty = ask["qty"].asDouble();
                    
                    if (qty == 0.0) {
                        ask_cache_.erase(price);
                    } else {
                        ask_cache_[price] = qty;
                    }
                    has_updates = true;
                }
            }
        }
        
        // Send full order book after processing updates
        if (has_updates) {
            notifyFullOrderBook();
        }
        
    } catch (const std::exception& e) {
        LOG_ERROR("[{}] Exception in parseV2Update: {}", exchange_name_, e.what());
    }
}

void KrakenConnector::sendSubscription() {
    try {
        // WebSocket v2 uses standard symbols (BTC/USD, not XBT/USD like v1)
        // Symbol should already be in BTC/USD format from constructor conversion
        
        // WebSocket v2 subscription format
        Json::Value subscribe;
        subscribe["method"] = "subscribe";
        subscribe["params"]["channel"] = "book";
        subscribe["params"]["symbol"].append(symbol_);
        subscribe["params"]["depth"] = order_book_depth_;
        subscribe["params"]["snapshot"] = true;
        
        Json::StreamWriterBuilder writer;
        std::string message = Json::writeString(writer, subscribe);
        
        websocketpp::lib::error_code ec;
        client_.send(connection_hdl_, message, websocketpp::frame::opcode::text, ec);
        
        if (ec) {
            LOG_ERROR("[{}] Send subscription failed: {}", exchange_name_, ec.message());
        } else {
            LOG_INFO("[{}] Sent subscription for {} (v2 API)", exchange_name_, symbol_);
        }
        
    } catch (const std::exception& e) {
        LOG_ERROR("[{}] Exception in sendSubscription: {}", exchange_name_, e.what());
    }
}

void KrakenConnector::notifyFullOrderBook() {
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

void KrakenConnector::notifyBidUpdate(double price, double quantity) {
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

void KrakenConnector::notifyAskUpdate(double price, double quantity) {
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
