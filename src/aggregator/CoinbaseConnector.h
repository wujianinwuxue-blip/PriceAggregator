#pragma once

#include "../common/ExchangeConnector.h"
#include <websocketpp/config/asio_client.hpp>
#include <websocketpp/client.hpp>
#include <json/json.h>

namespace aggregator {

typedef websocketpp::client<websocketpp::config::asio_tls_client> WebSocketClient;
typedef websocketpp::connection_hdl ConnectionHdl;

class CoinbaseConnector : public ExchangeConnector {
public:
    // Callback mode constructor (legacy)
    CoinbaseConnector();
    
    // SPSC mode constructor (high-performance)
    CoinbaseConnector(const std::string& exchange_name,
                     const std::string& symbol,
                     SPSCQueueCluster& queue_cluster,
                     const std::string& url,
                     int order_book_depth);
    
    ~CoinbaseConnector() override;
    
    void start() override;
    void stop() override;
    
private:
    void initializeClient();
    void run();
    void onMessage(ConnectionHdl hdl, WebSocketClient::message_ptr msg);
    void onOpen(ConnectionHdl hdl);
    void onClose(ConnectionHdl hdl);
    void onFail(ConnectionHdl hdl);
    
    void parseSnapshot(const Json::Value& data);
    void parseL2Update(const Json::Value& data);
    void parseLevel2Snapshot(const Json::Value& event);
    void parseLevel2Update(const Json::Value& event);
    void sendSubscription();
    void notifyFullOrderBook();
    void notifyBidUpdate(double price, double quantity);
    void notifyAskUpdate(double price, double quantity);
    
    WebSocketClient client_;
    ConnectionHdl connection_hdl_;
    std::thread ws_thread_;
    std::atomic<bool> running_;
    
    // Local order book cache (single-threaded, no mutex needed)
    std::map<double, double> bid_cache_;
    std::map<double, double> ask_cache_;
};

} // namespace aggregator
