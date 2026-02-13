#!/bin/bash
# Build with Thread Sanitizer (TSAN)
# Detects: data races, deadlocks, thread leaks

set -e

echo "========================================="
echo "Building with Thread Sanitizer (TSAN)"
echo "========================================="

# Create build directory
BUILD_DIR="build_tsan"
rm -rf "$BUILD_DIR"
mkdir -p "$BUILD_DIR"
cd "$BUILD_DIR"

# Configure with TSAN enabled
cmake -DCMAKE_BUILD_TYPE=Debug \
      -DENABLE_TSAN=ON \
      ..

# Build
echo ""
echo "Building targets..."
make -j$(nproc)

echo ""
echo "========================================="
echo "✓ Build complete with TSAN"
echo "========================================="
echo ""
echo "Usage:"
echo "  ./$BUILD_DIR/aggregator --config=config/aggregator_mock.conf"
echo "  ./$BUILD_DIR/run_tests"
echo ""
echo "TSAN will report data races and thread issues at runtime."
echo "Set TSAN_OPTIONS for more control:"
echo "  export TSAN_OPTIONS=halt_on_error=0:second_deadlock_stack=1"
echo ""
echo "Note: TSAN may report false positives in third-party libraries."
echo "Use suppressions file if needed (tsan_suppressions.txt)"
echo "========================================="
