#include "aggregator.grpc.pb.h"
#include "../common/Logger.h"
#include <grpcpp/grpcpp.h>
#include <iostream>
#include <memory>
#include <string>
#include <iomanip>
#include <signal.h>

using grpc::Channel;
using grpc::ClientContext;
using grpc::Status;

std::atomic<bool> running(true);
ClientContext* global_context = nullptr;

void signalHandler(int signal) {
    LOG_INFO("\nShutting down client...");
    running = false;
    
    // Cancel the gRPC context to interrupt blocking read
    if (global_context) {
        global_context->TryCancel();
    }
}

class AggregatorClient {
public:
    AggregatorClient(std::shared_ptr<Channel> channel)
        : stub_(aggregator::AggregatorService::NewStub(channel)) {}
    
    void subscribeToBBO() {
        aggregator::SubscriptionRequest request;
        request.set_symbol("BTCUSDT");
        
        ClientContext context;
        global_context = &context;
        aggregator::BestBidOffer bbo;
        
        std::unique_ptr<grpc::ClientReader<aggregator::BestBidOffer>> reader(
            stub_->SubscribeBBO(&context, request));
        
        LOG_INFO("=== Best Bid/Offer Publisher ===");
        
        while (reader->Read(&bbo) && running) {
            LOG_INFO("\n[{}] {}", bbo.timestamp(), bbo.symbol());
            LOG_INFO("  Best Bid: ${:.2f} ({:.4f} BTC) @ {}", 
                     bbo.best_bid_price(), bbo.best_bid_quantity(), bbo.best_bid_exchange());
            LOG_INFO("  Best Ask: ${:.2f} ({:.4f} BTC) @ {}", 
                     bbo.best_ask_price(), bbo.best_ask_quantity(), bbo.best_ask_exchange());
            LOG_INFO("  Spread:   ${:.2f}", bbo.spread());
        }
        
        global_context = nullptr;
        Status status = reader->Finish();
        if (!status.ok() && status.error_code() != grpc::StatusCode::CANCELLED) {
            LOG_ERROR("BBO subscription failed: {}", status.error_message());
        }
    }
    
    void subscribeToVolumeBands() {
        aggregator::SubscriptionRequest request;
        request.set_symbol("BTCUSDT");
        
        ClientContext context;
        global_context = &context;
        aggregator::VolumeBands bands;
        
        std::unique_ptr<grpc::ClientReader<aggregator::VolumeBands>> reader(
            stub_->SubscribeVolumeBands(&context, request));
        
        LOG_INFO("=== Volume Bands Publisher ===");
        
        while (reader->Read(&bands) && running) {
            LOG_INFO("\n[{}] {}", bands.timestamp(), bands.symbol());
            LOG_INFO("  Notional Value Bands:");
            
            for (const auto& band : bands.bands()) {
                double notional_m = band.notional_value() / 1000000.0;
                LOG_INFO("  {:5.1f}M: Bid ${:.2f} ({:.4f} BTC) | Ask ${:.2f} ({:.4f} BTC)", 
                         notional_m, band.bid_price(), band.bid_volume(), 
                         band.ask_price(), band.ask_volume());
            }
        }
        
        global_context = nullptr;
        Status status = reader->Finish();
        if (!status.ok() && status.error_code() != grpc::StatusCode::CANCELLED) {
            LOG_ERROR("Volume bands subscription failed: {}", status.error_message());
        }
    }
    
    void subscribeToPriceBands() {
        aggregator::SubscriptionRequest request;
        request.set_symbol("BTCUSDT");
        
        ClientContext context;
        global_context = &context;
        aggregator::PriceBands bands;
        
        std::unique_ptr<grpc::ClientReader<aggregator::PriceBands>> reader(
            stub_->SubscribePriceBands(&context, request));
        
        LOG_INFO("=== Price Bands Publisher ===");
        
        while (reader->Read(&bands) && running) {
            LOG_INFO("\n[{}] {}", bands.timestamp(), bands.symbol());
            LOG_INFO("  BBO: Bid ${:.2f} | Ask ${:.2f}", bands.bbo_bid(), bands.bbo_ask());
            LOG_INFO("  Price Bands (BBO +/- basis points):");
            
            for (const auto& band : bands.bands()) {
                LOG_INFO("  {:4d} bps: Bid ${:.2f} ({:.4f} BTC) | Ask ${:.2f} ({:.4f} BTC)", 
                         band.basis_points(), band.bid_price(), band.bid_volume(), 
                         band.ask_price(), band.ask_volume());
            }
        }
        
        global_context = nullptr;
        Status status = reader->Finish();
        if (!status.ok() && status.error_code() != grpc::StatusCode::CANCELLED) {
            LOG_ERROR("Price bands subscription failed: {}", status.error_message());
        }
    }
    
    void subscribeToOrderBook() {
        aggregator::SubscriptionRequest request;
        request.set_symbol("BTCUSDT");
        
        ClientContext context;
        global_context = &context;
        aggregator::OrderBookSnapshot snapshot;
        
        std::unique_ptr<grpc::ClientReader<aggregator::OrderBookSnapshot>> reader(
            stub_->SubscribeOrderBook(&context, request));
        
        LOG_INFO("=== Order Book Publisher ===");
        
        while (reader->Read(&snapshot) && running) {
            LOG_INFO("\n[{}] {}", snapshot.timestamp(), snapshot.symbol());
            
            LOG_INFO("  Bids (top 5):");
            int count = 0;
            for (const auto& bid : snapshot.bids()) {
                if (count++ >= 5) break;
                LOG_INFO("    ${:.2f} x {:.4f} @ {}", bid.price(), bid.quantity(), bid.exchange());
            }
            
            LOG_INFO("  Asks (top 5):");
            count = 0;
            for (const auto& ask : snapshot.asks()) {
                if (count++ >= 5) break;
                LOG_INFO("    ${:.2f} x {:.4f} @ {}", ask.price(), ask.quantity(), ask.exchange());
            }
        }
        
        global_context = nullptr;
        Status status = reader->Finish();
        if (!status.ok() && status.error_code() != grpc::StatusCode::CANCELLED) {
            LOG_ERROR("Order book subscription failed: {}", status.error_message());
        }
    }
    
private:
    std::unique_ptr<aggregator::AggregatorService::Stub> stub_;
};

int main(int argc, char** argv) {
    // Initialize logger for client
    aggregator::Logger::init("client", spdlog::level::info);
    
    signal(SIGINT, signalHandler);
    signal(SIGTERM, signalHandler);
    
    std::string server_address("localhost:50051");
    std::string client_type = "bbo"; // Default
    
    if (argc > 1) {
        client_type = argv[1];
    }
    
    if (argc > 2) {
        server_address = argv[2];
    }
    
    // Check for LOG_LEVEL environment variable
    if (const char* log_level = std::getenv("LOG_LEVEL")) {
        auto level = aggregator::Logger::parseLevel(log_level);
        aggregator::Logger::setLevel(level);
    }
    
    // Create channel to aggregator
    auto channel = grpc::CreateChannel(server_address, grpc::InsecureChannelCredentials());
    AggregatorClient client(channel);
    
    LOG_INFO("Connecting to aggregator at {}", server_address);
    
    // Subscribe based on client type
    if (client_type == "bbo") {
        client.subscribeToBBO();
    } else if (client_type == "volume") {
        client.subscribeToVolumeBands();
    } else if (client_type == "price") {
        client.subscribeToPriceBands();
    } else if (client_type == "book") {
        client.subscribeToOrderBook();
    } else {
        LOG_ERROR("Unknown client type: {}", client_type);
        LOG_ERROR("Valid types: bbo, volume, price, book");
        return 1;
    }
    
    aggregator::Logger::shutdown();
    return 0;
}
