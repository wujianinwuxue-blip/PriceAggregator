#pragma once

#include "../common/ExchangeConnector.h"
#include <websocketpp/config/asio_client.hpp>
#include <websocketpp/client.hpp>
#include <json/json.h>
#include <map>
#include <atomic>
#include <thread>

namespace aggregator {

typedef websocketpp::client<websocketpp::config::asio_tls_client> WebSocketClient;
typedef websocketpp::connection_hdl ConnectionHdl;

class KrakenConnector : public ExchangeConnector {
public:
    // Callback mode constructor (legacy)
    KrakenConnector();
    
    // SPSC mode constructor (high-performance)
    KrakenConnector(const std::string& exchange_name,
                   const std::string& symbol,
                   SPSCQueueCluster& queue_cluster,
                   const std::string& url,
                   int order_book_depth);
    
    ~KrakenConnector() override;
    
    void start() override;
    void stop() override;
    
private:
    void initializeClient();
    void run();
    void onMessage(ConnectionHdl hdl, WebSocketClient::message_ptr msg);
    void onOpen(ConnectionHdl hdl);
    void onClose(ConnectionHdl hdl);
    void onFail(ConnectionHdl hdl);
    
    void parseOrderBookData(const Json::Value& data);  // Legacy v1 method
    void parseV2Snapshot(const Json::Value& book_data);
    void parseV2Update(const Json::Value& book_data);
    void sendSubscription();
    void notifyFullOrderBook();
    void notifyBidUpdate(double price, double quantity);
    void notifyAskUpdate(double price, double quantity);
    
    WebSocketClient client_;
    ConnectionHdl connection_hdl_;
    std::thread ws_thread_;
    std::atomic<bool> running_;
    
    // Local order book cache to maintain full state (single-threaded, no mutex needed)
    std::map<double, double> bid_cache_;
    std::map<double, double> ask_cache_;
};

} // namespace aggregator
