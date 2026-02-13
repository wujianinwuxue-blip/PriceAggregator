#!/bin/bash

# Build script for PriceAggregator

set -e

echo "=== Building Price Aggregator ==="

# Create build directory
mkdir -p build
cd build

# Configure
echo "Configuring with CMake..."
cmake -DCMAKE_BUILD_TYPE=Release ..

# Build
echo "Building..."
make -j$(nproc)

echo ""
echo "=== Build Complete ==="
echo ""
echo "Binaries are located in: ./build/"
echo "  - aggregator: Aggregator service"
echo "  - client: Client application"
echo ""
echo "To run:"
echo "  ./build/aggregator              # Start aggregator service"
echo "  ./build/client bbo              # Start BBO client"
echo "  ./build/client volume           # Start volume bands client"
echo "  ./build/client price            # Start price bands client"
echo "  ./build/client book             # Start order book client"
echo ""
echo "Or use Docker:"
echo "  docker-compose up --build"
