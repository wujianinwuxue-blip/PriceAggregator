// test_spsc_queue.cpp
// Unit tests for SPSC (Single Producer Single Consumer) lock-free queue
// Tests basic operations, edge cases, and concurrent access patterns

#include "../../src/common/spsc_queue.h"
#include <gtest/gtest.h>
#include <thread>
#include <atomic>
#include <vector>
#include <chrono>

using namespace aggregator;

// ============================================================================
// Basic Operations Tests
// ============================================================================

TEST(SPSCQueueTest, DefaultConstruction) {
    SPSCQueue<int> queue(16);
    EXPECT_EQ(queue.capacity(), 16);
    EXPECT_TRUE(queue.empty());
    EXPECT_EQ(queue.size(), 0);
}

TEST(SPSCQueueTest, PowerOfTwoCapacity) {
    // Should round up to next power of 2
    SPSCQueue<int> queue1(10);
    EXPECT_EQ(queue1.capacity(), 16);  // Rounds up to 16
    
    SPSCQueue<int> queue2(1024);
    EXPECT_EQ(queue2.capacity(), 1024);  // Already power of 2
    
    SPSCQueue<int> queue3(1000);
    EXPECT_EQ(queue3.capacity(), 1024);  // Rounds up to 1024
}

TEST(SPSCQueueTest, BasicEnqueueDequeue) {
    SPSCQueue<int> queue(16);
    
    EXPECT_TRUE(queue.enqueue(42));
    EXPECT_FALSE(queue.empty());
    EXPECT_EQ(queue.size(), 1);
    
    int val;
    EXPECT_TRUE(queue.dequeue(val));
    EXPECT_EQ(val, 42);
    EXPECT_TRUE(queue.empty());
}

TEST(SPSCQueueTest, MultipleEnqueueDequeue) {
    SPSCQueue<int> queue(16);
    
    // Enqueue 10 items
    for (int i = 0; i < 10; i++) {
        int val = i;
        EXPECT_TRUE(queue.enqueue(std::move(val)));
    }
    EXPECT_EQ(queue.size(), 10);
    
    // Dequeue and verify order
    for (int i = 0; i < 10; i++) {
        int val;
        EXPECT_TRUE(queue.dequeue(val));
        EXPECT_EQ(val, i);
    }
    EXPECT_TRUE(queue.empty());
}

TEST(SPSCQueueTest, QueueFull) {
    SPSCQueue<int> queue(4);  // Capacity 4
    
    // Fill the queue
    for (int i = 0; i < 4; i++) {
        int val = i;
        EXPECT_TRUE(queue.enqueue(std::move(val)));
    }
    
    // Next enqueue should fail
    int overflow = 999;
    EXPECT_FALSE(queue.enqueue(std::move(overflow)));
    EXPECT_EQ(queue.size(), 4);
}

TEST(SPSCQueueTest, QueueEmpty) {
    SPSCQueue<int> queue(16);
    
    int val;
    EXPECT_FALSE(queue.dequeue(val));  // Cannot dequeue from empty queue
}

// ============================================================================
// Move Semantics Tests
// ============================================================================

TEST(SPSCQueueTest, MoveSemantics) {
    SPSCQueue<std::vector<int>> queue(16);
    
    std::vector<int> data{1, 2, 3, 4, 5};
    size_t original_capacity = data.capacity();
    
    EXPECT_TRUE(queue.enqueue(std::move(data)));
    EXPECT_TRUE(data.empty());  // Original should be moved-from
    
    std::vector<int> received;
    EXPECT_TRUE(queue.dequeue(received));
    EXPECT_EQ(received.size(), 5);
    EXPECT_EQ(received[0], 1);
    EXPECT_EQ(received[4], 5);
}

TEST(SPSCQueueTest, EmplaceConstruction) {
    SPSCQueue<std::pair<int, std::string>> queue(16);
    
    EXPECT_TRUE(queue.emplace(42, "hello"));
    
    std::pair<int, std::string> val;
    EXPECT_TRUE(queue.dequeue(val));
    EXPECT_EQ(val.first, 42);
    EXPECT_EQ(val.second, "hello");
}

// ============================================================================
// Wraparound Tests (Ring Buffer)
// ============================================================================

TEST(SPSCQueueTest, RingBufferWraparound) {
    SPSCQueue<int> queue(8);
    
    // Fill and drain multiple times to test wraparound
    for (int cycle = 0; cycle < 5; cycle++) {
        // Fill
        for (int i = 0; i < 8; i++) {
            int val = cycle * 100 + i;
            EXPECT_TRUE(queue.enqueue(std::move(val)));
        }
        
        // Drain
        for (int i = 0; i < 8; i++) {
            int val;
            EXPECT_TRUE(queue.dequeue(val));
            EXPECT_EQ(val, cycle * 100 + i);
        }
        
        EXPECT_TRUE(queue.empty());
    }
}

TEST(SPSCQueueTest, PartialFillDrain) {
    SPSCQueue<int> queue(64);
    
    // Partial fill, partial drain, repeat  
    // This tests wraparound with a steady-state pattern
    int enqueued_total = 0;
    int dequeued_total = 0;
    
    for (int i = 0; i < 50; i++) {
        // Enqueue 5 items
        for (int j = 0; j < 5; j++) {
            int val = enqueued_total++;
            EXPECT_TRUE(queue.enqueue(std::move(val)));
        }
        
        // Dequeue 4 items
        for (int j = 0; j < 4; j++) {
            int val;
            EXPECT_TRUE(queue.dequeue(val));
            EXPECT_EQ(val, dequeued_total++);
        }
    }
    
    // Net: 50 * (5-4) = 50 items remaining
    EXPECT_EQ(queue.size(), 50);
    
    // Drain remaining
    int val;
    while (queue.dequeue(val)) {
        EXPECT_EQ(val, dequeued_total++);
    }
    
    EXPECT_EQ(enqueued_total, dequeued_total);
}

// ============================================================================
// Concurrency Tests (Single Producer, Single Consumer)
// ============================================================================

TEST(SPSCQueueTest, ConcurrentProducerConsumer) {
    SPSCQueue<int> queue(1024);
    const size_t num_messages = 10000;
    std::atomic<bool> producer_done{false};
    std::atomic<size_t> messages_received{0};
    std::vector<int> errors;
    
    // Producer thread
    std::thread producer([&]() {
        for (size_t i = 0; i < num_messages; i++) {
            while (!queue.enqueue(static_cast<int>(i))) {
                std::this_thread::yield();
            }
        }
        producer_done = true;
    });
    
    // Consumer thread
    std::thread consumer([&]() {
        int expected = 0;
        while (!producer_done || !queue.empty()) {
            int val;
            if (queue.dequeue(val)) {
                if (val != expected) {
                    errors.push_back(val);
                }
                expected++;
                messages_received++;
            } else {
                std::this_thread::yield();
            }
        }
    });
    
    producer.join();
    consumer.join();
    
    EXPECT_EQ(messages_received, num_messages);
    EXPECT_TRUE(errors.empty()) << "Received " << errors.size() << " out-of-order messages";
    EXPECT_TRUE(queue.empty());
}

// Stress test - runs longer, use --gtest_also_run_disabled_tests to enable
TEST(SPSCQueueTest, HighThroughputStress) {
    SPSCQueue<int> queue(4096);
    const size_t num_messages = 1000000;  // 1M messages for real stress test
    std::atomic<size_t> sent{0};
    std::atomic<size_t> received{0};
    
    auto start = std::chrono::high_resolution_clock::now();
    
    std::thread producer([&]() {
        for (size_t i = 0; i < num_messages; i++) {
            while (!queue.enqueue(static_cast<int>(i))) {
                std::this_thread::yield();
            }
            sent++;
        }
    });
    
    std::thread consumer([&]() {
        int val;
        while (received < num_messages) {
            if (queue.dequeue(val)) {
                received++;
            }
        }
    });
    
    producer.join();
    consumer.join();
    
    auto end = std::chrono::high_resolution_clock::now();
    auto duration_ms = std::chrono::duration_cast<std::chrono::milliseconds>(end - start).count();
    double throughput = (num_messages * 1000.0) / duration_ms;
    
    EXPECT_EQ(sent, num_messages);
    EXPECT_EQ(received, num_messages);
    
    std::cout << "Throughput: " << static_cast<int>(throughput) << " messages/sec" << std::endl;
}

// ============================================================================
// Complex Data Types Tests
// ============================================================================

struct ComplexData {
    std::string str;
    std::vector<int> vec;
    double value;
    
    ComplexData() : str(""), vec(), value(0.0) {}
    ComplexData(std::string s, std::vector<int> v, double val) 
        : str(std::move(s)), vec(std::move(v)), value(val) {}
    
    ComplexData(ComplexData&&) noexcept = default;
    ComplexData& operator=(ComplexData&&) noexcept = default;
};

TEST(SPSCQueueTest, ComplexDataType) {
    SPSCQueue<ComplexData> queue(16);
    
    std::vector<int> test_vec{1, 2, 3, 4, 5};
    ComplexData data("test", std::move(test_vec), 3.14);
    
    EXPECT_TRUE(queue.enqueue(std::move(data)));
    
    ComplexData received;
    EXPECT_TRUE(queue.dequeue(received));
    EXPECT_EQ(received.str, "test");
    EXPECT_EQ(received.vec.size(), 5);
    EXPECT_DOUBLE_EQ(received.value, 3.14);
}

TEST(SPSCQueueTest, EmplaceComplexData) {
    SPSCQueue<ComplexData> queue(16);
    
    std::vector<int> vec{10, 20, 30};
    EXPECT_TRUE(queue.emplace("emplace_test", std::move(vec), 2.71));
    
    ComplexData received;
    EXPECT_TRUE(queue.dequeue(received));
    EXPECT_EQ(received.str, "emplace_test");
    EXPECT_EQ(received.vec[1], 20);
}

// ============================================================================
// Edge Cases
// ============================================================================

TEST(SPSCQueueTest, SingleElementCapacity) {
    SPSCQueue<int> queue(1);
    
    int val1 = 42;
    EXPECT_TRUE(queue.enqueue(std::move(val1)));
    int val2 = 43;
    EXPECT_FALSE(queue.enqueue(std::move(val2)));  // Full
    
    int val;
    EXPECT_TRUE(queue.dequeue(val));
    EXPECT_EQ(val, 42);
    EXPECT_TRUE(queue.empty());
    
    int val3 = 100;
    EXPECT_TRUE(queue.enqueue(std::move(val3)));  // Can enqueue again
}

TEST(SPSCQueueTest, LargeCapacity) {
    SPSCQueue<int> queue(65536);  // Large queue
    
    // Fill with 10k items
    for (int i = 0; i < 10000; i++) {
        int val = i;
        EXPECT_TRUE(queue.enqueue(std::move(val)));
    }
    
    EXPECT_EQ(queue.size(), 10000);
    
    // Verify all items
    for (int i = 0; i < 10000; i++) {
        int val;
        EXPECT_TRUE(queue.dequeue(val));
        EXPECT_EQ(val, i);
    }
}

// ============================================================================
// Performance Characteristics
// ============================================================================

// Stress test - runs longer, use --gtest_also_run_disabled_tests to enable
TEST(SPSCQueueTest, NoDataLossUnderLoad) {
    SPSCQueue<int> queue(2048);
    const size_t iterations = 500000;  // 500k iterations for thorough testing
    std::atomic<size_t> checksum_sent{0};
    std::atomic<size_t> checksum_received{0};
    
    std::thread producer([&]() {
        for (size_t i = 1; i <= iterations; i++) {
            while (!queue.enqueue(static_cast<int>(i))) {
                std::this_thread::yield();
            }
            checksum_sent += i;
        }
    });
    
    std::thread consumer([&]() {
        size_t count = 0;
        int val;
        while (count < iterations) {
            if (queue.dequeue(val)) {
                checksum_received += val;
                count++;
            }
        }
    });
    
    producer.join();
    consumer.join();
    
    EXPECT_EQ(checksum_sent, checksum_received);
}

