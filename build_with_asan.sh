#!/bin/bash
# Build with Address Sanitizer (ASAN)
# Detects: memory leaks, use-after-free, buffer overflows, etc.

set -e

echo "========================================="
echo "Building with Address Sanitizer (ASAN)"
echo "========================================="

# Create build directory
BUILD_DIR="build_asan"
rm -rf "$BUILD_DIR"
mkdir -p "$BUILD_DIR"
cd "$BUILD_DIR"

# Configure with ASAN enabled
cmake -DCMAKE_BUILD_TYPE=Debug \
      -DENABLE_ASAN=ON \
      ..

# Build
echo ""
echo "Building targets..."
make -j$(nproc)

echo ""
echo "========================================="
echo "✓ Build complete with ASAN"
echo "========================================="
echo ""
echo "Usage:"
echo "  ./$BUILD_DIR/aggregator --config=config/aggregator_mock.conf"
echo "  ./$BUILD_DIR/run_tests"
echo ""
echo "ASAN will report memory errors at runtime."
echo "Set ASAN_OPTIONS for more control:"
echo "  export ASAN_OPTIONS=halt_on_error=0:detect_leaks=1"
echo "========================================="
