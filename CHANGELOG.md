# Changelog

All notable changes to **Kafka Engine Simulator** are documented in this file.
Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and [Semantic Versioning](https://semver.org/).

## [2.0.0] - 2026-12-24

### Added
- **Versioned Build & Release Pipeline:** `package.json` version, build ref, and timestamp injected into the UI and emitted to `/build-info.json`; Git tag (`v*.*.*`) releases archive compiled `dist` bundles to GitHub Releases; one-click rollback via `workflow_dispatch` `ref` input; `.nvmrc` targeting Node 22 LTS; `scripts/release.sh` helper.
- **Authentic Kafka Engine:**
  - Murmur2 key hashing (`src/engine/murmur2.ts`) with live formula preview
  - Sticky (2.4+), Round-Robin, Key-Hash, and Manual partitioners
  - Real `replicationFactor`, per-replica `LEO`, `ISR`, async follower replication, `High Watermark (HW)`, `acks=0/1/all` + `min.insync.replicas` enforcement (`NOT_ENOUGH_REPLICAS`), `enable.idempotence` (`PID + seq`), `linger` batch accumulator
  - Broker crash (`RF=1` goes `OFFLINE`), `unclean.leader.election`, and broker restart with catch-up & ISR rejoin
  - Multi-topic manager & live partition expansion
  - Multi-consumer-group fan-out, `__consumer_offsets` per-partition tracking, `Range`/`Round-Robin`/`CooperativeSticky` rebalancing, `auto.offset.reset`, manual vs auto commit, offset rewind/replay, pause/resume, real `poll()`, idle consumer detection
- **Visual Flow & Inspectors:**
  - Live SVG packet flow overlay (Producer → Leader → Follower → Consumer)
  - Clickable Partition Log Inspector (messages, HW boundary, group cursors, replica lag table, `.log`/`.index` disk segments, live compaction)
  - Dynamic cluster health footer, produce/lag sparklines, and expandable plain-English narration log
- **Internals X-Ray Mode:** KRaft Control Plane (`@metadata`), Storage & Compaction (`.index` seek simulator), Network & Zero-Copy `sendfile()` Page Cache pipeline, and Wire RPC & `__consumer_offsets` trace.
- **Guided Interactive Scenarios:** 6 one-click labs (*Why Keys Matter*, *Fan-Out vs Load Balancing*, *Broker Crash & Leader Election*, *Hot Partition & Consumer Skew*, *Offset Reset & Time-Travel Replay*, *acks=all & min.insync.replicas*).

### Fixed
- Single shared `currentOffset` per consumer (replaced with per-topic-partition committed & live offsets).
- Lag collapsing to `0` when all consumers were removed.
- React 18 StrictMode double-registering `consumer-0` in dev mode.
- Hardcoded 20-segment progress bar cap, dead Force Poll button, one-way offline broker button, and static status footer.
- Removed unused `src/App.css` and updated `index.html` title and `README.md`.

## [1.2.0] - Initial Baseline
- Basic 3-column simulator (`Producer → Broker Cluster → Consumer Group`) with simplified round-robin leader assignment and simulated consumption heartbeat.
