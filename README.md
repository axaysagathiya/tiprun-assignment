# Kafka-Based Settlement Pipeline in Go

This repository contains a high-performance, resilient Kafka-based settlement pipeline written in Go. The pipeline processes real-time trade feeds from Hyperliquid's public WebSocket, aggregates trades into time and size-bounded batches, and submits them to a simulated blockchain network with full retry and dead-letter routing support.

---

## 1. Overview

The pipeline acts as a bridge between high-frequency exchange feeds and transactional blockchain environments. By leveraging **Redpanda** (a fast, single-binary Kafka alternative) for low-latency durability, the pipeline converts a continuous stream of market trades into structured, validated, and idempotent settlement batches.

---

## 2. Architecture

The pipeline consists of **four logical components** mapped across **three operational processes**:

```mermaid
graph TD
    HL_WS[Hyperliquid WS API] -->|WebSocket Stream| FA[Feed Adapter]
    FA -->|Publish Trades Key: Symbol| K_TRADES[Kafka Topic: trades]
    
    subgraph Process 2: Ingestor & Publisher
        K_TRADES -->|Consume Trades| INGEST[Trade Ingestor]
        INGEST -->|In-Memory Buffer| BATCH[Batch Publisher]
    end
    
    BATCH -->|Publish Batches Key: Batch ID| K_BATCHES[Kafka Topic: settlement_batches]
    
    subgraph Process 3: Chain Submitter
        K_BATCHES -->|Consume Batches| CS[Chain Submitter]
        CS -->|Validate & Retry Submit| MC[Mock Chain Client]
        CS -->|Route Poison Batches| K_DLQ[Kafka Topic: dead_letter]
    end
```

### Why Ingestor and Batch Publisher are Consolidated
The **Trade Ingestor** and **Batch Publisher** are consolidated into a **single Go process** to optimize performance and reduce infrastructural footprint:
* **Latency & Disk I/O Reduction:** Eliminates the necessity of a transit raw topic (e.g., `"raw_trades"`), reducing network hops and disk I/O overhead on the brokers.
* **Low-Overhead State Coordination:** Allows simple, thread-safe in-memory batching using Go channels and `time.Ticker` loops rather than requiring a distributed state store or transactional multi-topic coordination.
* **Resource Optimization:** Reduces Go boilerplate and simplifies container orchestration under a 4-6 hour build scope.

---

## 3. Functional Requirements

### In-Scope (4-6 Hour Build)
* **Core Go Engines:** Three lightweight binaries managing WS ingestion, batch publishing, and blockchain submission.
* **Redpanda Infrastructure:** Single-broker setup accessible locally on port `9092`.
* **In-Memory Batching:** Size threshold and age-based timeout flush mechanisms.
* **At-Least-Once Delivery:** Manual offset commit placement executed only after downstream writes succeed.
* **Resilience Protocols:** Exponential backoff retry loops for transient errors; Dead-Letter Queue (DLQ) routing for poison or stale batches.

### Out-of-Scope (Excluded Decisions)
* **Production-Grade Websocket Client:** Features like heartbeat ping-pong tracking, authenticated session renegotiation, and complex websocket reconnect delays.
* **Persistent In-Flight State:** WAL (Write-Ahead Log) or database to maintain batch buffers across service restarts.
* **Distributed Partition Coordination:** Handling rebalances or multi-replica partitions within the in-memory batcher state.
* **Telemetry & Metrics:** Prometheus exporter dashboards or OpenTelemetry tracers.

---

## 4. Kafka Message Schema & Hashing Strategy

### Kafka Partition Key Strategy
* **`trades` Topic (Key: Asset Symbol)**: Hashing by symbol (e.g., `BTC`) ensures that all trade events for a specific asset flow to the same partition. This guarantees strict chronological sequence preservation during consumption.
* **`settlement_batches` Topic (Key: Batch ID)**: Hashing by the batch UUID distributes work evenly across all partitions, maximizing parallel submission throughput while keeping batch-specific retries localized.

### Schema Definitions & JSON Examples

#### 1. TradeEvent (`trades` topic)
Captures individual trade details from the Hyperliquid websocket feed.
```json
{
  "trade_id": "0x5a3f2b...",
  "symbol": "BTC",
  "price": 95100.5,
  "size": 0.05,
  "side": "buy",
  "exchange_timestamp": "2026-07-04T09:42:37.89Z",
  "ingestion_timestamp": "2026-07-04T09:42:37.90Z",
  "sequence_number": 42
}
```

#### 2. SettlementBatch (`settlement_batches` topic)
Groups multiple trade events with structural metadata and an idempotency checksum.
```json
{
  "batch_id": "8f80baee-ca5a-4b2a-89a3-5c7423c93bf9",
  "trades": [
    {
      "trade_id": "0x5a3f2b...",
      "symbol": "BTC",
      "price": 95100.5,
      "size": 0.05,
      "side": "buy",
      "exchange_timestamp": "2026-07-04T09:42:37.89Z",
      "ingestion_timestamp": "2026-07-04T09:42:37.90Z",
      "sequence_number": 42
    }
  ],
  "created_at": "2026-07-04T09:42:37Z",
  "flush_reason": "size",
  "checksum": "c5a083f2a1b9c9f24e93d..."
}
```

---

## 5. Delivery Guarantees & Offset Commits

The pipeline guarantees **At-Least-Once Delivery** at each stage by deferring manual offset commits until downstream operations are successfully validated:

* **Trades Ingestor**: Fetches messages from `trades` using `FetchMessage`. Offsets are committed *only after* the assembled batch is successfully published to the `settlement_batches` topic.
* **Chain Submitter**: Fetches batches from `settlement_batches`. Offsets are committed *only after* the batch is successfully acknowledged by `mockchain.Submit()` or successfully written to the `dead_letter` topic.

> [!WARNING]
> **Exactly-Once Semantics (EOS) are not guaranteed.**
> If the `Chain Submitter` executes a transaction successfully on the blockchain but crashes *before* committing the Kafka offset, the replayed consumer will consume and submit the batch again. Handling this gap requires the downstream blockchain contract or node to check the batch `checksum` or `batch_id` against a ledger of settled transactions to perform **downstream idempotency checks**.

---

## 6. Failure Modes Matrix

| Failure Mode | Handled? | Action / Mitigation |
| :--- | :---: | :--- |
| **Broker Restart (Mid-Batch)** | **Yes** | Producer clients retry writes. The consumer group pauses offsets, retaining uncommitted raw trades in memory until the broker recovers. |
| **Process Crash (Mid-Batch)** | **Yes (Recovery)** | In-memory batch buffers are lost. However, because offsets are uncommitted, the restarted process re-consumes raw trades from the last commit point, reprocessing them. |
| **Duplicate Trades on WS Reconnect** | **Yes** | Re-subscribed feeds generate duplicate elements, which are caught and discarded by downstream chain client idempotency. |
| **Poison Message (Malformed JSON)** | **Yes** | Ingestor & Submitter parse validation errors and write raw payloads directly to `dead_letter` to prevent partition head-of-line blocking. |
| **Transient Chain Failures (Network)** | **Yes** | Retries 3 times using exponential backoff (base 500ms). |
| **Permanent Chain Failures (Nonce/Gas)**| **Yes** | Immediately bypasses retry attempts and routes the batch directly to the `dead_letter` DLQ. |
| **Split-Brain / Partition Rebalances** | **No** | Rebalances cause another worker to boot and re-consume raw trades in the same offsets. This produces duplicate batches, requiring downstream deduplication. |
| **Broker Disk / Cluster Corruption** | **No** | Local setup assumes Redpanda's single node does not suffer storage loss. |

---

## 7. Setup & Run Instructions

All operations are organized inside the `Makefile` and `docker-compose.yml` configurations.

### Prerequisites
* Go 1.21+
* Docker & Docker Compose

### Step 1: Start Redpanda Broker
Launch the local Redpanda container mapping Kafka APIs to port `9092`:
```bash
make up
```

### Step 2: Create Kafka Topics
Initialize required communication queues (`trades`, `settlement_batches`, and `dead_letter`):
```bash
make topics
```

### Step 3: Build Pipelines
Compile the Go binaries:
```bash
make build
```

### Step 4: Run Services
Execute the three pipeline binaries in the background. Structured JSON logs are routed to `logs/` and process IDs are saved in `.pid` files:
```bash
make run-all
```

### Stop Pipeline
To terminate all background pipeline components:
```bash
make stop-all
```

---

## 8. What I'd Do Differently With More Time

1. **Persistent Batch Buffers:** Instead of in-memory buffering, use a embedded database (e.g., RocksDB or BoltDB) to prevent losing partial batches on process crashes, reducing duplicate transactions downstream.
2. **On-Chain Idempotency Ledger:** Implement a mock smart-contract ledger mapping submitted batch checksums to reject duplicate tx hash settlements directly on the client side.
3. **Enhanced WebSocket Resiliency:** Equip the Feed Adapter with ping-pong heartbeats and customized connection reset monitors.
4. **Kafka Transactions (EOS):** Enable transaction coordinators in segmentio/kafka-go to achieve true exactly-once processing between Kafka input and output topics.
