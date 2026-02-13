#!/bin/bash
# Build with Undefined Behavior Sanitizer (UBSAN)
# Detects: integer overflows, null pointer dereference, etc.

set -e

echo "========================================="
echo "Building with Undefined Behavior Sanitizer (UBSAN)"
echo "========================================="

# Create build directory
BUILD_DIR="build_ubsan"
rm -rf "$BUILD_DIR"
mkdir -p "$BUILD_DIR"
cd "$BUILD_DIR"

# Configure with UBSAN enabled
cmake -DCMAKE_BUILD_TYPE=Debug \
      -DENABLE_UBSAN=ON \
      ..

# Build
echo ""
echo "Building targets..."
make -j$(nproc)

echo ""
echo "========================================="
echo "✓ Build complete with UBSAN"
echo "========================================="
echo ""
echo "Usage:"
echo "  ./$BUILD_DIR/aggregator --config=config/aggregator_mock.conf"
echo "  ./$BUILD_DIR/run_tests"
echo ""
echo "UBSAN will report undefined behavior at runtime."
echo "Set UBSAN_OPTIONS for more control:"
echo "  export UBSAN_OPTIONS=halt_on_error=0:print_stacktrace=1"
echo "========================================="
