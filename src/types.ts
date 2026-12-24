export type PartitionStrategy = 'sticky' | 'round-robin' | 'key-hash' | 'manual';
export type AcksMode = '0' | '1' | 'all';
export type CleanupPolicy = 'delete' | 'compact';
export type RebalanceStrategy = 'range' | 'round-robin' | 'cooperative-sticky';
export type AutoOffsetReset = 'earliest' | 'latest';
export type AppMode = 'overview' | 'internals';
export type InternalsTab = 'kraft' | 'storage' | 'pipeline' | 'protocol';

export interface KafkaMessage {
  id: string;
  key: string | null;
  value: string; // null tombstone represented as '__TOMBSTONE__' or null via isTombstone
  isTombstone?: boolean;
  offset: number;
  timestamp: number;
  partitionId: number;
  topic: string;
  producerId: string;
  sequenceNumber: number;
  acks: AcksMode;
  sizeBytes: number;
  compacted?: boolean;
  evicted?: boolean;
}

export interface LogSegment {
  id: number;
  baseOffset: number;
  endOffset: number;
  sizeBytes: number;
  isActive: boolean;
  createdAt: number;
  compactedCount: number;
  indexEntries: { offset: number; bytePosition: number; timestamp: number }[];
}

export interface KafkaPartition {
  id: number;
  topicId: string;
  leaderBrokerId: string | null; // null when offline (no ISR / unclean disabled)
  leaderEpoch: number;
  replicaBrokerIds: string[];
  isrBrokerIds: string[];
  replicaLEO: Record<string, number>;
  messages: KafkaMessage[];
  baseOffset: number; // Earliest retained offset (after retention eviction)
  logEndOffset: number; // Leader's next offset
  highWatermark: number; // min(LEO of all ISR brokers)
  status: 'online' | 'under-replicated' | 'offline';
  segments: LogSegment[];
  lastProduceTimestamp: number;
  lastReplicateTimestamp: number;
}

export interface KafkaTopic {
  id: string;
  name: string;
  partitions: number;
  replicationFactor: number;
  minInSyncReplicas: number;
  cleanupPolicy: CleanupPolicy;
  segmentSizeMessages: number;
  retentionMessages: number;
  createdAt: number;
}

export interface ConsumerGroupMember {
  id: string;
  assignedPartitions: number[];
  pausedPartitions: number[];
  status: 'active' | 'rebalancing' | 'paused' | 'idle';
  lastProcessedTimestamp: number;
  lastHeartbeatTimestamp: number;
  recordsConsumed: number;
  maxPollRecords: number;
  inFlightFetched: number;
}

export interface ConsumerGroup {
  id: string;
  topicId: string;
  members: ConsumerGroupMember[];
  coordinatorBrokerId: string;
  rebalanceStrategy: RebalanceStrategy;
  autoOffsetReset: AutoOffsetReset;
  autoCommit: boolean;
  state: 'Stable' | 'PreparingRebalance' | 'Empty';
  generationId: number;
  rebalanceTicksLeft: number;
  committedOffsets: Record<number, number>; // partitionId -> next offset committed in __consumer_offsets
  livePositions: Record<number, number>; // partitionId -> next offset fetched by consumer
  color: string;
}

export interface BrokerNode {
  id: string;
  numericId: number;
  host: string;
  rack: string;
  status: 'online' | 'offline' | 'catching-up';
  isController: boolean;
  cpuLoad: number;
  networkInRate: number;
  networkOutRate: number;
  pageCacheHits: number;
  pageCacheMisses: number;
  lastHeartbeat: number;
  startedAt: number;
}

export interface PendingBatch {
  topicId: string;
  partitionId: number;
  messages: { key: string | null; value: string; isTombstone?: boolean }[];
  createdAtTick: number;
  lingerTicks: number;
  maxBatchSize: number;
}

export interface MessageFlowEvent {
  id: string;
  type: 'produce' | 'replicate' | 'consume' | 'elect' | 'rebalance' | 'drop';
  topicId: string;
  partitionId: number;
  sourceBrokerId?: string;
  targetBrokerId?: string;
  consumerGroupId?: string;
  consumerId?: string;
  label?: string;
  timestamp: number;
}

export interface NarrationEntry {
  id: string;
  timestamp: number;
  category: 'produce' | 'replicate' | 'consume' | 'broker' | 'rebalance' | 'kraft' | 'storage' | 'error';
  title: string;
  detail: string;
}

export interface RpcLogEntry {
  id: string;
  timestamp: number;
  correlationId: number;
  apiName:
    | 'Produce'
    | 'Fetch'
    | 'Metadata'
    | 'FindCoordinator'
    | 'JoinGroup'
    | 'SyncGroup'
    | 'Heartbeat'
    | 'OffsetCommit'
    | 'LeaderAndIsr'
    | 'RaftVote'
    | 'RaftAppend';
  direction: 'REQ' | 'RES';
  from: string;
  to: string;
  summary: string;
  status: 'OK' | 'ERR';
  latencyMs: number;
}

export interface KraftMetadataRecord {
  offset: number;
  term: number;
  timestamp: number;
  type:
    | 'RegisterBrokerRecord'
    | 'BrokerStatusRecord'
    | 'TopicRecord'
    | 'PartitionRecord'
    | 'PartitionChangeRecord'
    | 'LeaderChangeRecord'
    | 'ConfigRecord';
  summary: string;
}

export interface MetricSample {
  tick: number;
  produced: number;
  consumed: number;
  lag: number;
  underReplicated: number;
}

export interface PipelineStageSnapshot {
  stage: 'socket' | 'processor' | 'channel' | 'handler' | 'purgatory' | 'pagecache' | 'disk';
  label: string;
  sublabel: string;
  activeCount: number;
  detail: string;
}

export interface ProduceResult {
  accepted: number;
  rejected: number;
  buffered: number;
  partitionIds: number[];
  error?: string;
}

export interface ScenarioDefinition {
  id: string;
  title: string;
  badge: string;
  summary: string;
  difficulty: 'Beginner' | 'Intermediate' | 'Advanced';
  steps: {
    title: string;
    explanation: string;
    actionLabel: string;
    actionKey: string;
  }[];
}

export interface ClusterConfig {
  replicationDelayTicks: number; // How many ticks followers take per message
  uncleanLeaderElection: boolean;
  acks: AcksMode;
  enableIdempotence: boolean;
  partitionStrategy: PartitionStrategy;
  manualPartition: number;
  lingerTicks: number; // 0 = immediate flush
  batchSizeLimit: number;
  simSpeed: number; // 0.25, 0.5, 1, 2, 4
  paused: boolean;
}
