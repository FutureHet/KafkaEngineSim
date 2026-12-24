# Kafka Engine Simulator v2.0

An interactive, browser-based **Apache Kafka simulator and internals lab** built for engineers learning Kafka end-to-end — from producers, keys, partitions, and consumer groups all the way down to KRaft metadata quorums, on-disk log segments, ISR replication, and zero-copy `sendfile()` page cache streaming.

## What You Can Explore

### Overview Mode (`Producer → Broker Cluster → Consumer Groups`)
- **Live Animated Packet Flow:** SVG bezier packets travel from Producer → Leader Broker, Leader → Follower replicas, and Leader → Consumer.
- **Faithful Producer Semantics:**
  - Authentic Kafka **Murmur2** key hashing with live formula preview (`murmur2(key) & 0x7fffffff % N`)
  - **Sticky Partitioner** (Kafka 2.4+ keyless default), **Round-Robin**, and **Manual Partition** override
  - Configurable `acks=0 / 1 / all`, `enable.idempotence` (`PID + Sequence`), `linger` batching accumulator, tombstones, and continuous auto-stream
- **Real Replication, ISR & Failover:**
  - Both **Leader (`L-# ★`)** and **Follower (`F-#`)** replicas render on their actual brokers
  - Asynchronous follower catch-up separates **Log End Offset (LEO)** from **High Watermark (HW)**
  - `acks=all` enforces `min.insync.replicas` (rejects with `NOT_ENOUGH_REPLICAS` when degraded)
  - Kill **and restart** brokers to watch leader elections, controller re-election, offline partitions (`RF=1`), or follower catch-up & ISR rejoin
- **Multi-Topic & Multi-Consumer-Group:**
  - Create topics with custom partitions, RF, `min.insync.replicas`, cleanup policy (`delete`/`compact`), and segment roll size
  - Expand partitions live (with hash-affinity warning)
  - Run multiple independent consumer groups (`analytics-group`, `billing-group`, etc.) to visualize **fan-out vs load balancing**
  - Proper per-partition offsets stored in `__consumer_offsets`, `Range` / `Round-Robin` / `CooperativeSticky` rebalancing, `auto.offset.reset`, manual vs auto commit, offset rewind/replay, pause/resume, real single `poll()`, and idle consumer explanations
- **Clickable Partition Log Inspector:** Inspect append-only records, HW committed boundary, consumer group cursor pins, replica lag table, `.log`/`.index` disk segments, and run live log compaction.

### Internals X-Ray Mode
- **KRaft Control Plane:** Raft term, Active Controller, quorum voters, and live `@metadata` log
- **Storage & Compaction:** On-disk segments per partition, interactive sparse `.index` offset lookup, and compaction triggers
- **Network & Page Cache Pipeline:** `SocketServer → Network Threads → RequestChannel → I/O Handler Pool → RequestPurgatory → OS Page Cache (zero-copy sendfile)`
- **Wire Protocol & Coordinator:** Filterable live RPC trace (`Produce`, `Fetch`, `Metadata`, `JoinGroup`, `SyncGroup`, `OffsetCommit`, `LeaderAndIsr`, `RaftAppend`, `RaftVote`) and `__consumer_offsets` state

### Guided Interactive Scenarios
One-click walkthroughs covering:
1. Why Keys Matter (Sticky vs Murmur2 ordering)
2. Fan-Out vs Load Balancing (Multi-group + Idle consumer)
3. Broker Crash & Leader Election (Degraded writes + Restart catch-up)
4. Hot Partition & Consumer Skew
5. Offset Reset & Time-Travel Replay
6. `acks=all` & `min.insync.replicas`

## Local Development

```bash
npm install
npm run dev
```

Build & lint:

```bash
npm run build
npm run lint
```

## Tech Stack
- **React 18** + **TypeScript** + **Vite**
- **Tailwind CSS** + **Framer Motion** + **Lucide Icons**
