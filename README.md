# 🏗️ Shadow Exchange: Distributed Matching Engine

Shadow Exchange is a distributed matching engine designed for high throughput and low-latency trading. It leverages the **Raft Consensus Algorithm** for strict serializability and fault tolerance, and **gRPC** for efficient communication.

## 🚀 Key Features

-   **Deterministic Matching:** Price-Time Priority matching algorithm ensuring fairness and predictability.
-   **Fault Tolerance:** 3-node Raft cluster that survives leader failures with automatic re-election.
-   **Performance:** Targetting 50k+ Orders/Sec with <1ms p99 latency (network-dependent).
-   **Observability:** Built-in Prometheus metrics for real-time latency and throughput tracking.
- **Chaos Engineering Tools:** Scripts to inject faults (kill primary) and verify data integrity across nodes.

---

## 🏆 Performance Achievement

Under high-intensity stress testing on a 3-node distributed cluster (Docker), Shadow Exchange achieved:

- **Peak Throughput:** ~44,300+ Orders/Sec
- **Success Rate:** 100% (at 500,000 consecutive orders)
- **Consistency:** Bit-for-bit parity across all nodes verified post-load via `audit` tool.

*Benchmark performed with 500k orders across 200 concurrent workers.*

---

## 🛠️ Prerequisites

Ensure you have the following installed:
-   [Go 1.24+](https://go.dev/dl/)
-   [Docker](https://www.docker.com/products/docker-desktop/) & [Docker Compose](https://docs.docker.com/compose/install/)

---

## 🏁 Quick Start

### 1. Clone and Build
```bash
git clone <repository-url>
cd shadowstock
go mod download
```

### 2. Launch the Cluster
Spin up a 3-node distributed cluster using Docker Compose:
```bash
docker-compose up --build -d
```
*Wait ~5 seconds for the nodes to perform their initial leader election.*

### 3. Generate Load
Send 10,000 orders to the cluster at a rate of 1,000 orders/sec:
```bash
# Build the tool first
go build -o loadgen ./scripts/loadgen

# Run load generator (pointing to node 1)
./loadgen -addr localhost:50051 -rate 1000 -duration 10
```

---

## 🧪 Chaos & Reliability Testing

### Kill the Leader
Discover and stop the current Raft leader to trigger a failover:
```bash
go build -o killprimary ./scripts/killprimary
./killprimary -host localhost
```

### Integrity Audit
Verify that all nodes have identical trade histories and active orders (bit-for-bit parity):
```bash
go build -o audit ./scripts/audit
./audit -host localhost
```

### Throughput Stress Test
Find the breaking point of your system where p99 latency exceeds 1ms:
```bash
go build -o stresstest ./scripts/stresstest
./stresstest -addr localhost:50051
```

---

## 📊 Monitoring

The server exposes Prometheus metrics on port `9090` (mapped to `9091`, `9092`, and `9093` on your host).

| Metric | Description |
|---|---|
| `order_ingress_latency_seconds` | Time from RPC ingress to Raft log-append. |
| `order_commit_latency_seconds` | Time from ingress to order matching & commit. |
| `orders_accepted_total` | Total orders successfully sequenced. |
| `trades_executed_total` | Total successful matches. |

**Check metrics manually:**
```bash
curl http://localhost:9091/metrics
```

---

## 🏗️ Architecture

-   **Core:** TreeMap-based Order Book for O(log N) price access and FIFO queues for time transparency.
-   **Consensus:** Custom Raft implementation (Follower, Candidate, Leader states) with log replication and snapshotting.
-   **Transport:** gRPC with Protocol Buffers for structured, high-speed networking.
-   **Storage:** In-memory state machine with Raft log-based persistence and periodic snapshotting.
