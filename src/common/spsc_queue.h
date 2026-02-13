// spsc_queue.h
// SPSC (Single Producer Single Consumer) Lock-Free Queue
// Pure C++11 implementation for high-frequency market data processing
// 
// Key Features:
// - Bounded ring buffer with power-of-2 capacity
// - Cache-line alignment to prevent false sharing
// - Lightweight memory ordering (acquire/release)
// - Move semantics and emplace support for zero-copy
// - No external dependencies (pure C++11)
//
// Usage:
//   SPSCQueue<OrderBookUpdate> queue(2048);
//   // Producer thread: queue.enqueue(std::move(data)) or queue.emplace(args...)
//   // Consumer thread: queue.dequeue(data)

#pragma once
#include <cstddef>
#include <cstdint>
#include <atomic>
#include <type_traits>
#include <utility>
#include <new>

namespace aggregator {

// Cache line size: 64 bytes (common for x86/x64 architectures)
constexpr std::size_t CACHE_LINE_SIZE = 64;

// Cache-line aligned template: aligns T to 64-byte boundary to prevent false sharing
template <typename T>
struct CacheLineAligned {
    alignas(CACHE_LINE_SIZE) T value;

    // Constructors: forward T's interface
    CacheLineAligned() : value() {}
    explicit CacheLineAligned(const T& v) : value(v) {}
    explicit CacheLineAligned(T&& v) noexcept : value(std::move(v)) {}

    // Overload * and -> for convenience
    T& operator*() noexcept { return value; }
    const T& operator*() const noexcept { return value; }
    T* operator->() noexcept { return &value; }
    const T* operator->() const noexcept { return &value; }

    // Assignment operators
    CacheLineAligned& operator=(const T& v) {
        value = v;
        return *this;
    }
    CacheLineAligned& operator=(T&& v) noexcept {
        value = std::move(v);
        return *this;
    }
};

// SPSC Lock-Free Queue Template Class
// T must be move-constructible or trivially destructible
template <typename T>
class SPSCQueue {
public:
    // Constructor: capacity must be power of 2, otherwise it will be rounded up
    explicit SPSCQueue(std::size_t capacity) : capacity_(next_power_of_two(capacity)) {
        static_assert(std::is_trivially_destructible<T>::value || std::is_move_constructible<T>::value,
                      "T must be trivially destructible or move constructible");
        // Allocate ring buffer memory: uninitialized, will construct in-place later
        buffer_ = static_cast<T*>(operator new(capacity_ * sizeof(T)));
        read_idx_.value = 0;
        write_idx_.value = 0;
    }

    // Destructor: destroy elements in buffer and free memory
    ~SPSCQueue() {
        // Destroy undequeued elements
        if (!std::is_trivially_destructible<T>::value) {
            std::size_t r = read_idx_.value.load(std::memory_order_relaxed);
            std::size_t w = write_idx_.value.load(std::memory_order_relaxed);
            for (std::size_t i = r; i < w; ++i) {
                buffer_[i & (capacity_ - 1)].~T();
            }
        }
        // Free buffer memory
        operator delete(buffer_);
    }

    // Disable copy and move: SPSC queue is unique per producer-consumer pair
    SPSCQueue(const SPSCQueue&) = delete;
    SPSCQueue& operator=(const SPSCQueue&) = delete;
    SPSCQueue(SPSCQueue&&) = delete;
    SPSCQueue& operator=(SPSCQueue&&) = delete;

    // Enqueue: move semantics, non-blocking, returns true on success, false if full
    // Called by producer thread, supports zero-copy data transfer
    template <typename U = T>
    bool enqueue(U&& val) noexcept(std::is_nothrow_move_constructible<U>::value) {
        static_assert(std::is_convertible<U&&, T&&>::value, "U must be convertible to T");
        const std::size_t w = write_idx_.value.load(std::memory_order_relaxed); // Producer reads own write index, relaxed
        const std::size_t next_w = w + 1;
        const std::size_t r = read_idx_.value.load(std::memory_order_acquire);  // Cross-thread read of read index, acquire

        // Queue full: write_idx + 1 - read_idx > capacity
        if (next_w - r > capacity_) {
            return false;
        }

        // Calculate ring buffer slot, use bit operation instead of modulo
        const std::size_t slot = w & (capacity_ - 1);
        // Construct element in-place: move semantics, avoid copy
        new (buffer_ + slot) T(std::forward<U>(val));
        // Release write index update, ensure element construction happens before index update
        write_idx_.value.store(next_w, std::memory_order_release);
        return true;
    }

    // Emplace: construct element in-place in queue slot, zero-copy, non-blocking
    // Use for temporary objects, avoid intermediate copy, higher performance than enqueue
    template <typename... Args>
    bool emplace(Args&&... args) noexcept(std::is_nothrow_constructible<T, Args&&...>::value) {
        const std::size_t w = write_idx_.value.load(std::memory_order_relaxed);
        const std::size_t next_w = w + 1;
        const std::size_t r = read_idx_.value.load(std::memory_order_acquire);

        if (next_w - r > capacity_) {
            return false;
        }

        const std::size_t slot = w & (capacity_ - 1);
        // Construct element in-place: perfect forwarding of arguments
        new (buffer_ + slot) T(std::forward<Args>(args)...);
        write_idx_.value.store(next_w, std::memory_order_release);
        return true;
    }

    // Dequeue: move semantics, non-blocking, returns true on success, false if empty
    // Called by consumer thread, moves element to val
    bool dequeue(T& val) noexcept(std::is_nothrow_move_assignable<T>::value) {
        const std::size_t r = read_idx_.value.load(std::memory_order_relaxed); // Consumer reads own read index, relaxed
        const std::size_t w = write_idx_.value.load(std::memory_order_acquire);  // Cross-thread read of write index, acquire

        // Queue empty: read_idx == write_idx
        if (r == w) {
            return false;
        }

        // Calculate slot, move element to val
        const std::size_t slot = r & (capacity_ - 1);
        val = std::move(buffer_[slot]);
        // Destroy original element in queue
        buffer_[slot].~T();
        // Release read index update, ensure element read happens before index update
        read_idx_.value.store(r + 1, std::memory_order_release);
        return true;
    }

    // Check if queue is empty (only called by consumer thread, meaningless for producer)
    bool empty() const noexcept {
        const std::size_t r = read_idx_.value.load(std::memory_order_relaxed);
        const std::size_t w = write_idx_.value.load(std::memory_order_acquire);
        return r == w;
    }

    // Get queue capacity (power of 2)
    std::size_t capacity() const noexcept { return capacity_; }

    // Get current number of elements in queue (approximate, not guaranteed exact in lock-free context)
    // Only for monitoring purposes
    std::size_t size() const noexcept {
        const std::size_t r = read_idx_.value.load(std::memory_order_relaxed);
        const std::size_t w = write_idx_.value.load(std::memory_order_acquire);
        return w - r;
    }

private:
    // Helper function: calculate smallest power of 2 greater than or equal to n
    std::size_t next_power_of_two(std::size_t n) const noexcept {
        if (n == 0) return 1;
        --n;
        n |= n >> 1;
        n |= n >> 2;
        n |= n >> 4;
        n |= n >> 8;
        n |= n >> 16;
#if defined(__x86_64__) || defined(_WIN64)
        n |= n >> 32;
#endif
        return ++n;
    }

    // Core members: read/write indices (cache-line aligned, isolated in different cache lines)
    CacheLineAligned<std::atomic<std::size_t>> read_idx_;  // Consumer exclusive, only modified by consumer
    CacheLineAligned<std::atomic<std::size_t>> write_idx_; // Producer exclusive, only modified by producer
    T* buffer_;                                             // Ring buffer, uninitialized memory
    std::size_t capacity_;                                  // Queue capacity (power of 2)
};

} // namespace aggregator
