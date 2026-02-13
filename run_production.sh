#!/bin/bash
# Start script for SPSC aggregator with live exchanges

echo "=========================================="
echo "Starting SPSC Aggregator - Production Mode"
echo "=========================================="
echo ""
echo "WARNING: This will connect to live exchanges:"
echo "  - Binance (wss://stream.binance.com)"
echo "  - Coinbase (wss://ws-feed.exchange.coinbase.com)"
echo "  - Kraken (wss://ws.kraken.com)"
echo ""
echo "Features:"
echo "  - Lock-free SPSC queue cluster"
echo "  - Real-time order book aggregation"
echo "  - gRPC streaming API"
echo ""
echo "Press Ctrl+C to stop"
echo "=========================================="
echo ""

cd "$(dirname "$0")"

# Check if binary exists
if [ ! -f "build/aggregator" ]; then
    echo "Error: aggregator not found. Please run:"
    echo "  cd build && make -j\$(nproc)"
    exit 1
fi

# Check if config file exists
if [ ! -f "config/aggregator.conf" ]; then
    echo "Error: config/aggregator.conf not found"
    exit 1
fi

# Run aggregator with production configuration
./build/aggregator --config=config/aggregator.conf
