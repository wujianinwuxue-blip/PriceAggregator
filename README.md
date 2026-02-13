# Cryptocurrency Price Aggregator

A high-performance C++ service that aggregates BTCUSDT order book data from multiple cryptocurrency exchanges (Binance, Coinbase, Kraken) and provides real-time market data through gRPC streaming APIs.

## System Architecture

```
╔═══════════════════════════════════════════════════════════════════════════════════════════════╗
║                              CRYPTOCURRENCY PRICE AGGREGATOR                                  ║
╠═══════════════════════════════════════════════════════════════════════════════════════════════╣
║                                                                                               ║
║                               ┌───────────────────────────────────────────┐                   ║
║                               │         EXCHANGE LAYER                    │                   ║
║                               │                                           │                   ║
║    ┌─────────────────────┐    │   ┌─────────┐  ┌─────────┐  ┌─────────┐   │                   ║
║    │   binance.com       │    │   │ Binance │  │Coinbase │  │ Kraken  │   │                   ║
║    │   WebSocket Feed    │─── ┼──►│  WS API │  │  WS API │  │  WS API │───┼───── Input        ║
║    │   BTCUSDT OrderBook │    │   │  :8443  │  │  :443   │  │  :443   │   │                   ║
║    └─────────────────────┘    │   └────┬────┘  └────┬────┘  └────┬────┘   │                   ║
║                               │        │            │            │        │                   ║
║                               └────────┼────────────┼────────────┼────────┘                   ║
║                                        │            │            │                            ║
║                              ┌─────────▼────────────▼────────────▼─────────┐                  ║
║                              │            SPSC QUEUE CLUSTER               │                  ║
║                              │  ┌─────────┐   ┌─────────┐ ┌─────────┐      │                  ║
║                              │  │ Queue #1│   │ Queue #2│ │ Queue #3│  ... │                  ║
║                              │  │ (lock-  │   │ (lock-  │ │ (lock-  │      │                  ║
║                              │  │  free)  │   │  free)  │ │  free)  │      │                  ║
║                              │  └────┬────┘   └────┬────┘ └────┬────┘      │                  ║
║                              └───────┼─────────────┼───────────┼───────────┘                  ║
║                                      │             │           │                              ║
║                                      └────────────┬┴───────────┘                              ║
║                                                   │                                           ║
║                              ┌────────────────────▼──────────────────────┐                    ║
║                              │         AGGREGATOR ENGINE                 │                    ║
║                              │                                           │                    ║
║                              │   ┌─────────────────────────────────────┐ │                    ║
║                              │   │       Order Book Manager            │ │                    ║
║                              │   │  ┌─────────┐ ┌─────────┐ ┌─────────┐│ │                    ║
║                              │   │  │ Binance │ │Coinbase │ │ Kraken  ││ │                    ║
║                              │   │  │  Book   │ │  Book   │ │  Book   ││ │                    ║
║                              │   │  └────┬────┘ └────┬────┘ └────┬────┘│ │                    ║
║                              │   │       └──────────┬──────────┘       │ │                    ║
║                              │   │          Consolidated Book          │ │                    ║
║                              │   └─────────────────────────────────────┘ │                    ║
║                              │                                           │                    ║
║                              │         gRPC Server :50051                │                    ║
║                              └─────────────────────┬─────────────────────┘                    ║
║                                                    │                                          ║
║                              ┌─────────────────────┼─────────────────────┐                    ║
║                              │         CLIENT LAYER                      │                    ║
║                              │                                           │                    ║
║         ┌────────────────────┼─────────────────────┼─────────────────────┼────────┐           ║
║         │                    │                     │                     │        │           ║
║    ┌────▼─────┐        ┌─────▼─────┐        ┌─────▼─────┐        ┌─────▼─────┐    │           ║
║    │    BBO   │        │  Volume   │        │  Price    │        │   Order   │    │           ║
║    │  Client  │        │  Bands    │        │  Bands    │        │   Book    │    │           ║
║    │          │        │  Client   │        │  Client   │        │  Client   │    │           ║
║    └──────────┘        └───────────┘        └───────────┘        └───────────┘    │           ║
║                                                                                   │           ║
╚═══════════════════════════════════════════════════════════════════════════════════════════════╝
```

## SPSC Queue Architecture

```
┌─────────────────────────────────────────────────────────────────────────┐
│                     SPSC QUEUE DATA FLOW                                │
├─────────────────────────────────────────────────────────────────────────┤
│                                                                         │
│  EXCHANGE        INPUT QUEUES           AGGREGATOR        OUTPUT QUEUES │
│  LAYER           (SPSC)                  THREAD            (SPSC)       │
│                                                                         │
│  ┌───────┐    ┌──────────────────┐    ┌────────────┐   ┌─────────────┐  │
│  │Binance│───►│  SPSC Queue #1   │    │            │   │             │  │
│  │       │    │                  │    │  Order     │   │ SPSC Queue A│──► BBO Client
│  └───────┘    │ (Binance → Agg)  │    │   Book     │   │             │  │
│               └──────────────────┘    │            │   ├─────────────┤  │
│                                       │  Aggrega-  │   │             │  │
│  ┌───────┐    ┌──────────────────┐    │   tion     │   │SPSC Queue B │──► Volume Client
│  │Coinbase│───►│  SPSC Queue #2  │───►│            │   │             │  │
│  │       │    │                  │    │            │   ├─────────────┤  │
│  └───────┘    │ (Coinbase → Agg) │    │            │   │             │  │
│               └──────────────────┘    │            │   │SPSC Queue C │──► Price Client
│                                       │            │   │             │  │
│  ┌───────┐    ┌──────────────────┐    │            │   ├─────────────┤  │
│  │Kraken │───►│  SPSC Queue #3   │───►│            │   │             │  │
│  │       │    │                  │    │            │   │SPSC Queue D │──► Book Client
│  └───────┘    │ (Kraken → Agg)   │    └────────────┘   │             │  │
│               └──────────────────┘                     └─────────────┘  │
│                                                                         │
│  ◄────────── LOCK-FREE, ZERO CAS OPERATIONS ──────────►                 │
│                                                                         │
└─────────────────────────────────────────────────────────────────────────┘
```

### How SPSC Works

- **Input Queues**: Each exchange has its own dedicated SPSC queue writing to the aggregator
  - Binance → Queue #1 (single producer: Binance thread)
  - Coinbase → Queue #2 (single producer: Coinbase thread)
  - Kraken → Queue #3 (single producer: Kraken thread)

- **Aggregator Thread** (single consumer): Reads from all input queues

- **Output Queues**: Each client type gets its own dedicated queue
  - BBO Client, Volume Client, Price Client, Book Client

### Why SPSC?

| Feature | Benefit |
|---------|---------|
| Lock-free | Zero locks, zero CAS operations |
| Zero-copy | Move semantics for data transfer |
| No contention | Each queue has one producer |
| Cache-friendly | Ring buffer with cache-line alignment |
| Low latency | ~30μs average end-to-end |

## Quick Start

```bash
# Build
cd build && make -j$(nproc)

# Run with mock data
MOCK_MODE=1 ./aggregator

# Run client
./client bbo
```

## Components

### Aggregator Service
- Connects to exchanges via WebSocket
- Subscribes to BTCUSDT order book feeds
- Exposes gRPC streaming endpoints on port 50051

### Exchange Connectors

| Exchange | Protocol | Depth |
|----------|----------|-------|
| Binance | WebSocket (depth20@100ms) | 20 levels |
| Coinbase | WebSocket (level2) | Snapshot + incremental |
| Kraken | WebSocket (book) | 10 levels |
| MockConnector | Simulated | Configurable |

### Client Types
- **BBO** - Best Bid/Offer with spread
- **Volume Bands** - Execution prices for 1M/5M/10M/25M/50M USD
- **Price Bands** - Volume at BBO +/- 50/100/200/500/1000 bps
- **Order Book** - Full consolidated snapshot

## Building

```bash
# Install dependencies (Ubuntu)
sudo apt-get install -y cmake build-essential libgrpc++-dev libprotobuf-dev \
    libssl-dev libboost-system-dev libjsoncpp-dev

# Build
mkdir build && cd build
cmake -DCMAKE_BUILD_TYPE=Release ..
make -j$(nproc)
```

## Running

```bash
# Start aggregator (mock mode)
MOCK_MODE=1 ./build/aggregator

# Start clients
./build/client bbo localhost:50051      # Best Bid/Offer
./build/client volume localhost:50051   # Volume Bands
./build/client price localhost:50051    # Price Bands
./build/client book localhost:50051      # Order Book
```

## Testing

```bash
./run_tests.sh
```

## Docker Deployment

### Services

| Service | Container Name | Port | Description |
|---------|----------------|------|-------------|
| aggregator | `price_aggregator` | 50051 | Main aggregator service |
| client_bbo | `client_bbo` | - | Best Bid/Offer client |
| client_volume | `client_volume` | - | Volume Bands client |
| client_price | `client_price` | - | Price Bands client |
| client_book | `client_book` | - | Order Book client |

### Deployment Commands

```bash
# Build and start all services
docker-compose up --build

# Start all services in background
docker-compose up -d --build

# Start specific service
docker-compose up -d aggregator

# Stop all services
docker-compose down

# View logs
docker-compose logs -f aggregator
docker-compose logs -f client_bbo
```

### Environment Variables

| Variable | Description | Default |
|----------|-------------|---------|
| LOG_LEVEL | Logging level (DEBUG, INFO, WARN, ERROR) | INFO |
| SYMBOL | Trading symbol | BTCUSDT |

## Checking Logs

### Docker Container Logs

```bash
# All services
docker-compose logs -f

# Specific service
docker-compose logs -f aggregator
docker-compose logs -f client_bbo

# Last 100 lines
docker-compose logs --tail=100 aggregator
```

### Persistent Log Files

Logs are persisted in local directories:

```
logs/
├── aggregator/     # Main service logs
├── client_bbo/     # BBO client logs
├── client_volume/  # Volume client logs
├── client_price/   # Price client logs
└── client_book/    # Book client logs
```

### Docker Driver Logs

- **Driver**: json-file
- **Max size**: 5MB per file
- **Max files**: 2-3 per service
- **Compression**: Enabled

```bash
# View raw JSON logs
docker logs price_aggregator

# Follow in real-time
docker logs -f price_aggregator

# View with timestamps
docker logs -t price_aggregator
```

### Example Logs

#### Aggregator Statistics Log

```
[2026-02-13 10:27:50.715] [info] [10] === Aggregator Statistics ===
[2026-02-13 10:27:50.715] [info] [10] Total Updates Processed: 828973
[2026-02-13 10:27:50.715] [info] [10] Total Consolidations Published: 828973
[2026-02-13 10:27:50.715] [info] [10] Average Processing Rate: 54.77 updates/sec
[2026-02-13 10:27:50.715] [info] [10] Average Publishing Rate: 54.77 consolidations/sec
[2026-02-13 10:27:50.715] [info] [10] Exchange Queue Sizes:
[2026-02-13 10:27:50.715] [info] [10]   Binance: 0
[2026-02-13 10:27:50.715] [info] [10]   Coinbase: 0
[2026-02-13 10:27:50.715] [info] [10]   Kraken: 0
[2026-02-13 10:27:50.715] [info] [10] Consumer Queue Sizes:
[2026-02-13 10:27:50.715] [info] [10]   grpc_subscriber_0: 0
[2026-02-13 10:27:50.715] [info] [10]   grpc_subscriber_1: 0
[2026-02-13 10:27:50.715] [info] [10]   grpc_subscriber_2: 0
[2026-02-13 10:27:50.715] [info] [10]   grpc_subscriber_3: 0
[2026-02-13 10:27:50.715] [info] [10]   monitor_consumer: 1024
```


```
# Startup
[2026-02-13 10:27:45.123] [info] Logger initialized: aggregator
[2026-02-13 10:27:45.124] [info] OrderBookAggregator thread started for BTCUSDT
[2026-02-13 10:27:45.125] [info] Aggregator loop started, monitoring 3 exchanges

# Exchange connection
[2026-02-13 10:27:46.001] [info] Connected to Binance WebSocket
[2026-02-13 10:27:46.002] [info] Subscribed to BTCUSDT order book

# Shutdown
[2026-02-13 10:30:00.000] [info] Stopping OrderBookAggregator thread for BTCUSDT...
[2026-02-13 10:30:00.100] [info] OrderBookAggregator thread stopped for BTCUSDT
```

#### BBO (Best Bid/Offer) Stream

```
[2026-02-13 18:29:50.509] [info] [80416] [80416]   Best Bid: $66884.63 (0.1653 BTC) @ Binance
[2026-02-13 18:29:50.509] [info] [80416] [80416]   Best Ask: $66830.00 (0.0236 BTC) @ Kraken
[2026-02-13 18:29:50.509] [info] [80416] [80416]   Spread:   $-54.63
[2026-02-13 18:29:50.514] [info] [80416] [80416]
[1770978590513] BTCUSDT
[2026-02-13 18:29:50.514] [info] [80416] [80416]   Best Bid: $66884.63 (0.1653 BTC) @ Binance
[2026-02-13 18:29:50.514] [info] [80416] [80416]   Best Ask: $66830.00 (0.0236 BTC) @ Kraken
[2026-02-13 18:29:50.514] [info] [80416] [80416]   Spread:   $-54.63
```

#### Full Order Book Stream

```
[2026-02-13 18:30:11.272] [info] [80515] [80515]   Bids (top 5):
[2026-02-13 18:30:11.272] [info] [80515] [80515]     $66899.99 x 1.7934 @ Binance
[2026-02-13 18:30:11.272] [info] [80515] [80515]     $66899.98 x 0.0004 @ Binance
[2026-02-13 18:30:11.272] [info] [80515] [80515]     $66899.97 x 0.0004 @ Binance
[2026-02-13 18:30:11.272] [info] [80515] [80515]     $66899.49 x 0.0002 @ Binance
[2026-02-13 18:30:11.272] [info] [80515] [80515]     $66899.48 x 0.0662 @ Binance
[2026-02-13 18:30:11.272] [info] [80515] [80515]   Asks (top 5):
[2026-02-13 18:30:11.272] [info] [80515] [80515]     $66840.00 x 0.1575 @ Kraken
[2026-02-13 18:30:11.272] [info] [80515] [80515]     $66840.50 x 0.0002 @ Kraken
[2026-02-13 18:30:11.272] [info] [80515] [80515]     $66842.40 x 0.0001 @ Kraken
[2026-02-13 18:30:11.272] [info] [80515] [80515]     $66845.70 x 0.0001 @ Kraken
[2026-02-13 18:30:11.272] [info] [80515] [80515]     $66847.29 x 0.1143 @ Coinbase
```

## Benchmarks

### Running Benchmarks

```bash
# Run full benchmark suite
./run_benchmark.sh

# Run individual benchmark with custom settings
./build/benchmark --messages 100000 --exchanges 3 --capacity 2048

# High load test
./build/benchmark --messages 1000000

# Stress test with small queue
./build/benchmark --capacity 512 --messages 50000
```

### Benchmark Suites

| Benchmark | Description | Default Messages |
|-----------|-------------|------------------|
| Raw SPSC | Single queue enqueue/dequeue performance | 100K |
| Queue Cluster | Multi-producer SPSC cluster | 100K |
| Full System | End-to-end with aggregator | 100K |

### Performance Metrics

The benchmark measures:

- **Throughput**: Messages processed per second
- **Latency**: Enqueue, dequeue, and end-to-end latency (μs)
  - Min, Avg, P50, P95, P99, Max

### Benchmark Results

#### Test 1: Default (100K messages, 3 exchanges)

| Metric | Value |
|--------|-------|
| **Raw SPSC Throughput** | 179,856 msg/sec |
| Enqueue P50 | 0.10 μs |
| Dequeue P50 | 0.70 μs |
| **Queue Cluster Throughput** | 606,061 msg/sec (202,020/exchange) |
| E2E Latency P99 | 4.10 μs |
| **Full System Throughput** | 31,279 consolidations/sec |
| Consumer Latency P99 | 28.10 μs |

#### Test 2: High Load (1M messages, 3 exchanges)

| Metric | Value |
|--------|-------|
| **Raw SPSC Throughput** | 182,382 msg/sec |
| Enqueue P50 | 0.10 μs |
| Dequeue P50 | 0.70 μs |
| **Queue Cluster Throughput** | 616,903 msg/sec (205,634/exchange) |
| E2E Latency P99 | 4.10 μs |
| **Full System Throughput** | 31,176 consolidations/sec |
| Consumer Latency P99 | 25.40 μs |

#### Test 3: Many Exchanges (100K messages, 5 exchanges)

| Metric | Value |
|--------|-------|
| **Queue Cluster Throughput** | 602,410 msg/sec (200,803/exchange) |
| E2E Latency P99 | 5.00 μs |
| **Full System Throughput** | 20,488 consolidations/sec |
| Consumer Latency P99 | 58.60 μs |

#### Test 4: Small Queue (50K messages, capacity=512)

| Metric | Value |
|--------|-------|
| **Raw SPSC Throughput** | 182,482 msg/sec |
| **Queue Cluster Throughput** | 595,238 msg/sec |
| E2E Latency P99 | 4.60 μs |
| **Full System Throughput** | 31,827 consolidations/sec |
| Consumer Latency P99 | 13.70 μs |

### Configuration Options

| Option | Description | Default |
|--------|-------------|---------|
| `--messages` | Number of messages to process | 100000 |
| `--exchanges` | Number of exchange producers | 3 |
| `--capacity` | SPSC queue capacity | 2048 |
| `--no-latency` | Skip latency measurement | false |
| `--verbose` | Verbose output | false |
