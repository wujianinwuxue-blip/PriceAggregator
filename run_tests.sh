#!/bin/bash

# run_tests.sh
# Script to build and run all unit tests for PriceAggregator

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo "======================================"
echo "  PriceAggregator Unit Test Suite"
echo "======================================"
echo ""

# Check if Google Test is installed
if ! dpkg -l | grep -q libgtest-dev; then
    echo -e "${RED}Error: Google Test not installed${NC}"
    echo "Install with: apt-get install libgtest-dev"
    exit 1
fi

# Create build directory for tests
TEST_BUILD_DIR="build_tests"
if [ -d "$TEST_BUILD_DIR" ]; then
    echo -e "${YELLOW}Cleaning previous test build...${NC}"
    rm -rf $TEST_BUILD_DIR
fi

mkdir -p $TEST_BUILD_DIR
cd $TEST_BUILD_DIR

# Configure with CMake
echo -e "${YELLOW}Configuring tests with CMake...${NC}"
cmake .. -DCMAKE_BUILD_TYPE=Debug

# Build tests
echo -e "${YELLOW}Building test suite...${NC}"
make run_tests -j$(nproc)

if [ $? -ne 0 ]; then
    echo -e "${RED}Build failed!${NC}"
    exit 1
fi

echo ""
echo "======================================"
echo "  Running Unit Tests"
echo "======================================"
echo ""

# Run tests (exclude stress tests by default - they're disabled with DISABLED_ prefix)
# To run stress tests, use: ./run_tests --gtest_also_run_disabled_tests
./run_tests --gtest_color=yes "$@"

TEST_RESULT=$?

echo ""
echo "======================================"
if [ $TEST_RESULT -eq 0 ]; then
    echo -e "${GREEN}  ALL TESTS PASSED  ✓${NC}"
else
    echo -e "${RED}  SOME TESTS FAILED  ✗${NC}"
fi
echo "======================================"

exit $TEST_RESULT
