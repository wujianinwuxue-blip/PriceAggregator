# Cryptocurrency Price Aggregator

A high-performance C++ service that aggregates BTCUSDT order book data from multiple cryptocurrency exchanges (Binance, Coinbase, Kraken) and provides real-time market data through gRPC streaming APIs.

## System Architecture

```
╔═══════════════════════════════════════════════════════════════════════════════════════════════╗
║                              CRYPTOCURRENCY PRICE AGGREGATOR                                  ║
╠═══════════════════════════════════════════════════════════════════════════════════════════════╣
║                                                                                               ║
║                               ┌───────────────────────────────────────────┐                            ║
║                               │         EXCHANGE LAYER                    │                            ║
║                               │                                           │                            ║
║    ┌─────────────────────┐    │   ┌─────────┐  ┌─────────┐  ┌─────────┐   │                    ║
║    │   binance.com       │    │   │ Binance │  │Coinbase │  │ Kraken  │   │                            ║
║    │   WebSocket Feed    │─── ┼──►│  WS API │  │  WS API │  │  WS API │───┼───── Input                ║
║    │   BTCUSDT OrderBook │    │   │  :8443  │  │  :443   │  │  :443   │   │                            ║
║    └─────────────────────┘    │   └────┬────┘  └────┬────┘  └────┬────┘   │                            ║
║                               │        │            │            │        │                            ║
║                               └────────┼────────────┼────────────┼────────┘                            ║
║                                        │            │            │                                     ║
║                              ┌─────────▼────────────▼────────────▼─────────┐                          ║
║                              │            SPSC QUEUE CLUSTER                 │                          ║
║                              │  ┌─────────┐   ┌─────────┐ ┌─────────┐        │                          ║
║                              │  │ Queue #1│   │ Queue #2│ │ Queue #3│  ...   │                          ║
║                              │  │ (lock-  │   │ (lock-  │ │ (lock-  │        │                          ║
║                              │  │  free)  │   │  free)  │ │  free)  │        │                          ║
║                              │  └────┬────┘   └────┬────┘ └────┬────┘        │                          ║
║                              └────────┼────────────┼────────────┼────────────┘                          ║
║                                       │            │            │                                      ║
║                                       └────────────┬┴────────────┘                                      ║
║                                                    │                                                   ║
║                              ┌─────────────────────▼─────────────────────┐                            ║
║                              │         AGGREGATOR ENGINE                  │                            ║
║                              │                                            │                            ║
║                              │   ┌─────────────────────────────────────┐  │                            ║
║                              │   │       Order Book Manager            │  │                            ║
║                              │   │  ┌─────────┐ ┌─────────┐ ┌─────────┐│  │                            ║
║                              │   │  │ Binance │ │Coinbase │ │ Kraken  ││  │                            ║
║                              │   │  │  Book   │ │  Book   │ │  Book   ││  │                            ║
║                              │   │  └────┬────┘ └────┬────┘ └────┬────┘│  │                            ║
║                              │   │       └──────────┬──────────┘       │  │                            ║
║                              │   │          Consolidated Book          │  │                            ║
║                              │   └─────────────────────────────────────┘  │                            ║
║                              │                                            │                            ║
║                              │         gRPC Server :50051                 │                            ║
║                              └─────────────────────┬──────────────────────┘                            ║
║                                                    │                                                  ║
║                              ┌─────────────────────┼─────────────────────┐                            ║
║                              │         CLIENT LAYER                      │                            ║
║                              │                                           │                            ║
║         ┌────────────────────┼─────────────────────┼─────────────────────┼────────┐                  ║
║         │                    │                     │                     │        │                  ║
║    ┌────▼─────┐        ┌─────▼─────┐        ┌─────▼─────┐        ┌─────▼─────┐    │                  ║
║    │    BBO   │        │  Volume   │        │  Price    │        │   Order   │    │                  ║
║    │  Client  │        │  Bands    │        │  Bands    │        │   Book    │    │                  ║
║    │          │        │  Client   │        │  Client   │        │  Client   │    │                  ║
║    └──────────┘        └───────────┘        └───────────┘        └───────────┘    │                  ║
║                                                                                   │                  ║
╚══════════════════════════════════════════════════════════════════════════════════════════════════════╝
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
