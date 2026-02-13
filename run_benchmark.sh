#!/bin/bash
# run_benchmark.sh
# Runs SPSC benchmark suite with various configurations

set -e

echo "Building benchmark..."
cd build
make -j$(nproc) benchmark
cd ..

echo ""
echo "╔════════════════════════════════════════╗"
echo "║  Running SPSC Benchmark Suite          ║"
echo "╚════════════════════════════════════════╝"
echo ""

# Benchmark 1: Default (100K messages)
echo "Test 1: Default configuration (100K messages)"
./build/benchmark

echo ""
echo "================================================"
echo ""

# Benchmark 2: High load (1M messages)
echo "Test 2: High load (1M messages)"
./build/benchmark --messages 1000000

echo ""
echo "================================================"
echo ""

# Benchmark 3: Many exchanges
echo "Test 3: Many exchanges (5 exchanges)"
./build/benchmark --exchanges 5

echo ""
echo "================================================"
echo ""

# Benchmark 4: Small queue (stress test)
echo "Test 4: Small queue capacity (512)"
./build/benchmark --capacity 512 --messages 50000

echo ""
echo "╔════════════════════════════════════════╗"
echo "║  All Benchmarks Complete!              ║"
echo "╚════════════════════════════════════════╝"
echo ""
