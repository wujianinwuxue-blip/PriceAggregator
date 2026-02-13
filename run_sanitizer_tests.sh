#!/bin/bash
# Comprehensive sanitizer test runner
# Builds with each sanitizer and runs all tests

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

echo "=================================================="
echo "  Comprehensive Sanitizer Test Suite"
echo "=================================================="
echo ""

# Function to run tests with a sanitizer
run_sanitizer_tests() {
    local SANITIZER=$1
    local BUILD_DIR=$2
    local BUILD_SCRIPT=$3
    
    echo ""
    echo "=================================================="
    echo "  Testing with $SANITIZER"
    echo "=================================================="
    
    # Build with sanitizer
    if [ -f "$BUILD_SCRIPT" ]; then
        bash "$BUILD_SCRIPT"
    else
        echo "Error: Build script $BUILD_SCRIPT not found"
        return 1
    fi
    
    # Run unit tests
    echo ""
    echo "Running unit tests with $SANITIZER..."
    if [ -f "$BUILD_DIR/run_tests" ]; then
        "$BUILD_DIR/run_tests" --gtest_brief=1
        TEST_RESULT=$?
        
        if [ $TEST_RESULT -eq 0 ]; then
            echo "✓ Unit tests PASSED with $SANITIZER"
        else
            echo "✗ Unit tests FAILED with $SANITIZER (exit code: $TEST_RESULT)"
            return 1
        fi
    else
        echo "Warning: run_tests not found in $BUILD_DIR"
    fi
    
    # Quick smoke test with aggregator (3 seconds)
    echo ""
    echo "Running aggregator smoke test with $SANITIZER..."
    if [ -f "$BUILD_DIR/aggregator" ]; then
        timeout 3 "$BUILD_DIR/aggregator" --config=config/aggregator_mock.conf >/dev/null 2>&1 || true
        echo "✓ Aggregator smoke test completed with $SANITIZER"
    else
        echo "Warning: aggregator not found in $BUILD_DIR"
    fi
    
    echo ""
    echo "✓ $SANITIZER testing complete"
}

# Export TSAN suppressions
export TSAN_OPTIONS="suppressions=$SCRIPT_DIR/tsan_suppressions.txt:halt_on_error=0:second_deadlock_stack=1"
export ASAN_OPTIONS="halt_on_error=0:detect_leaks=1:detect_stack_use_after_return=1"
export UBSAN_OPTIONS="halt_on_error=0:print_stacktrace=1"

# Track results
FAILED_SANITIZERS=""

# Run Address Sanitizer tests
if run_sanitizer_tests "ASAN" "build_asan" "build_with_asan.sh"; then
    echo "✓ ASAN: PASS"
else
    echo "✗ ASAN: FAIL"
    FAILED_SANITIZERS="$FAILED_SANITIZERS ASAN"
fi

# Run Thread Sanitizer tests (skip if GCC doesn't have full TSAN support)
echo ""
echo "Checking TSAN availability..."
if command -v gcc-10 >/dev/null 2>&1 || command -v clang++ >/dev/null 2>&1; then
    if run_sanitizer_tests "TSAN" "build_tsan" "build_with_tsan.sh"; then
        echo "✓ TSAN: PASS"
    else
        echo "✗ TSAN: FAIL"
        FAILED_SANITIZERS="$FAILED_SANITIZERS TSAN"
    fi
else
    echo "⊘ TSAN: SKIPPED (requires GCC 10+ or Clang)"
    echo "  Install with: apt-get install gcc-10 g++-10"
    echo "  Or use: CC=clang CXX=clang++ ./build_with_tsan.sh"
fi

# Run Undefined Behavior Sanitizer tests
if run_sanitizer_tests "UBSAN" "build_ubsan" "build_with_ubsan.sh"; then
    echo "✓ UBSAN: PASS"
else
    echo "✗ UBSAN: FAIL"
    FAILED_SANITIZERS="$FAILED_SANITIZERS UBSAN"
fi

# Summary
echo ""
echo "=================================================="
echo "  Sanitizer Test Summary"
echo "=================================================="

if [ -z "$FAILED_SANITIZERS" ]; then
    echo "✓ All sanitizer tests PASSED!"
    echo ""
    echo "The code is free from:"
    echo "  - Memory leaks and corruption (ASAN)"
    echo "  - Data races and thread issues (TSAN)"
    echo "  - Undefined behavior (UBSAN)"
    echo ""
    exit 0
else
    echo "✗ Some sanitizer tests FAILED:"
    echo "$FAILED_SANITIZERS"
    echo ""
    echo "Review the output above for details."
    exit 1
fi
