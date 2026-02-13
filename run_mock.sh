#!/bin/bash
# Quick start script for SPSC aggregator in mock mode

echo "=========================================="
echo "Starting SPSC Aggregator in Mock Mode"
echo "=========================================="
echo ""
echo "Features:"
echo "  - Lock-free SPSC queue cluster"
echo "  - 30,000+ updates/sec throughput"
echo "  - ~30us average latency"
echo "  - Zero CAS operations"
echo "  - Real-time statistics every 5 seconds"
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
if [ ! -f "config/aggregator_mock.conf" ]; then
    echo "Error: config/aggregator_mock.conf not found"
    exit 1
fi

# Run aggregator with mock configuration
./build/aggregator --config=config/aggregator_mock.conf
