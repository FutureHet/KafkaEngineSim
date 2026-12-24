import {
  AcksMode,
  AutoOffsetReset,
  BrokerNode,
  CleanupPolicy,
  ClusterConfig,
  ConsumerGroup,
  ConsumerGroupMember,
  KafkaMessage,
  KafkaPartition,
  KafkaTopic,
  KraftMetadataRecord,
  MessageFlowEvent,
  MetricSample,
  NarrationEntry,
  PendingBatch,
  PipelineStageSnapshot,
  ProduceResult,
  RebalanceStrategy,
  RpcLogEntry,
  ScenarioDefinition,
} from '../types';
import { kafkaMurmur2, toPositive } from './murmur2';

type FlowCallback = (event: MessageFlowEvent) => void;

const GROUP_COLORS = ['#00ffaa', '#ff9f43', '#00d2ff', '#ff6b9d', '#c56cf0'];
const RACKS = ['az-1a', 'az-1b', 'az-1c'];
const MAX_MESSAGES_PER_PARTITION_DEFAULT = 240;
const MAX_NARRATION = 70;
const MAX_RPCS = 90;
const MAX_METRICS = 32;
const ISR_LAG_THRESHOLD = 2;

export const SCENARIOS: ScenarioDefinition[] = [
  {
    id: 'keys-ordering',
    title: 'Why Keys Matter',
    badge: 'Partitioning',
    summary: 'Compare keyless sticky routing against deterministic Murmur2 key-based ordering.',
    difficulty: 'Beginner',
    steps: [
      {
        title: 'Reset to clean 3-broker cluster',
        explanation: 'Starts a fresh `order-stream` topic (3 partitions, RF=2) with one consumer group.',
        actionLabel: 'Setup Cluster',
        actionKey: 'keys:setup',
      },
      {
        title: 'Send keyless events (Sticky)',
        explanation: 'Keyless records stick to a single batch partition for throughput, then rotate on new batches.',
        actionLabel: 'Send 6 Keyless',
        actionKey: 'keys:keyless',
      },
      {
        title: 'Send keyed events for `user_42`',
        explanation: 'Every message with key `user_42` hashes via Murmur2 to the exact same partition — guaranteeing strict order.',
        actionLabel: 'Send 5x user_42',
        actionKey: 'keys:keyed',
      },
      {
        title: 'Inspect partition log',
        explanation: 'Click the highlighted partition to confirm all `user_42` offsets sit sequentially inside one log.',
        actionLabel: 'Inspect Target',
        actionKey: 'keys:inspect',
      },
    ],
  },
  {
    id: 'fanout-vs-lb',
    title: 'Fan-Out vs Load Balancing',
    badge: 'Consumer Groups',
    summary: 'See two consumer groups read the same events independently while consumers inside one group share partitions.',
    difficulty: 'Beginner',
    steps: [
      {
        title: 'Prepare 6-partition topic',
        explanation: 'Creates `order-stream` with 6 partitions and adds a second group `billing-group`.',
        actionLabel: 'Setup 2 Groups',
        actionKey: 'fanout:setup',
      },
      {
        title: 'Publish 12 events',
        explanation: 'Notice BOTH `analytics-group` and `billing-group` receive all 12 events (independent offsets!).',
        actionLabel: 'Publish 12',
        actionKey: 'fanout:produce',
      },
      {
        title: 'Scale `analytics-group` to 4 consumers',
        explanation: 'Partitions split across members inside `analytics-group` without affecting `billing-group`.',
        actionLabel: 'Scale Group',
        actionKey: 'fanout:scale',
      },
      {
        title: 'Add a 7th consumer (Idle)',
        explanation: 'With 6 partitions and 7 consumers, the extra member sits IDLE — max parallelism equals partition count.',
        actionLabel: 'Trigger Idle',
        actionKey: 'fanout:idle',
      },
    ],
  },
  {
    id: 'broker-failover',
    title: 'Broker Crash & Leader Election',
    badge: 'Replication & ISR',
    summary: 'Compare zero-downtime failover (RF=2) vs partition unavailability (RF=1) when a broker dies.',
    difficulty: 'Intermediate',
    steps: [
      {
        title: 'Setup RF=2 topic & produce',
        explanation: 'Seeds `order-stream` with RF=2 across 3 brokers and sends 9 messages so followers sync.',
        actionLabel: 'Seed Cluster',
        actionKey: 'failover:setup',
      },
      {
        title: 'Crash broker-0 (Controller + Leader)',
        explanation: 'KRaft elects a new Controller and promotes in-sync followers to Leader with zero data loss.',
        actionLabel: 'Kill broker-0',
        actionKey: 'failover:kill',
      },
      {
        title: 'Produce while degraded',
        explanation: 'Topic is under-replicated, yet writes still succeed on remaining ISR replicas.',
        actionLabel: 'Write 6 Events',
        actionKey: 'failover:write',
      },
      {
        title: 'Restart broker-0 & watch catch-up',
        explanation: 'broker-0 rejoins as a follower, catches up from leader LEO, and re-enters the ISR.',
        actionLabel: 'Restart broker-0',
        actionKey: 'failover:restart',
      },
    ],
  },
  {
    id: 'hot-partition',
    title: 'Hot Partition & Consumer Skew',
    badge: 'Operations',
    summary: 'Flood one popular key and watch a single broker and consumer saturate while others sit idle.',
    difficulty: 'Intermediate',
    steps: [
      {
        title: 'Scale to 3 consumers',
        explanation: 'One consumer owns each of the 3 partitions — balanced under normal traffic.',
        actionLabel: 'Balance 3x3',
        actionKey: 'hot:setup',
      },
      {
        title: 'Pause consumers & flood key `vip_store`',
        explanation: 'Sending 30 events with identical key forces 100% of load onto one partition and one broker.',
        actionLabel: 'Flood Hot Key',
        actionKey: 'hot:flood',
      },
      {
        title: 'Resume consumers',
        explanation: 'Watch two consumers finish instantly while one works through the entire lag backlog alone.',
        actionLabel: 'Resume Polling',
        actionKey: 'hot:resume',
      },
    ],
  },
  {
    id: 'offset-replay',
    title: 'Offset Reset & Time-Travel Replay',
    badge: 'Durability',
    summary: 'Kafka keeps messages after consumption — seek committed offsets back to 0 to reprocess history.',
    difficulty: 'Beginner',
    steps: [
      {
        title: 'Produce & consume 10 events',
        explanation: 'Messages remain stored in immutable on-disk segments even after `analytics-group` reaches Lag = 0.',
        actionLabel: 'Seed & Drain',
        actionKey: 'replay:setup',
      },
      {
        title: 'Seek group offsets to 0',
        explanation: 'Updates `__consumer_offsets` back to offset 0 — immediately creating Lag = 10.',
        actionLabel: 'Rewind to 0',
        actionKey: 'replay:rewind',
      },
      {
        title: 'Inspect append-only log',
        explanation: 'Open Partition 0 to watch the consumer cursor sweep forward over the original immutable records.',
        actionLabel: 'Open P-0 Log',
        actionKey: 'replay:inspect',
      },
    ],
  },
  {
    id: 'acks-durability',
    title: 'acks=all & min.insync.replicas',
    badge: 'Internals',
    summary: 'See how strict durability rejects writes when ISR shrinks below `min.insync.replicas`.',
    difficulty: 'Advanced',
    steps: [
      {
        title: 'Configure RF=3, min.isr=2, acks=all',
        explanation: 'Creates `payments-ledger` requiring at least 2 in-sync replicas to acknowledge every write.',
        actionLabel: 'Setup Strict',
        actionKey: 'acks:setup',
      },
      {
        title: 'Kill broker-1 (ISR: 3 → 2)',
        explanation: 'Still meets `min.insync.replicas = 2`, so `acks=all` writes succeed.',
        actionLabel: 'Kill broker-1',
        actionKey: 'acks:kill1',
      },
      {
        title: 'Kill broker-2 (ISR: 2 → 1)',
        explanation: 'Now ISR drops below `min.isr=2`! Producing with `acks=all` fails with `NOT_ENOUGH_REPLICAS`.',
        actionLabel: 'Kill broker-2',
        actionKey: 'acks:kill2',
      },
      {
        title: 'Attempt write under acks=all',
        explanation: 'Observe the broker rejecting the ProduceRequest to protect against silent data loss.',
        actionLabel: 'Test Write',
        actionKey: 'acks:try',
      },
    ],
  },
];

export class KafkaSimulator {
  topics: Map<string, KafkaTopic> = new Map();
  partitions: Map<string, KafkaPartition[]> = new Map();
  brokers: BrokerNode[] = [];
  consumerGroups: Map<string, ConsumerGroup> = new Map();
  pendingBatches: Map<string, PendingBatch> = new Map();

  narrationLog: NarrationEntry[] = [];
  rpcLog: RpcLogEntry[] = [];
  kraftMetadataLog: KraftMetadataRecord[] = [];
  metricsHistory: MetricSample[] = [];
  kraftTerm = 1;
  tickCount = 0;

  config: ClusterConfig = {
    replicationDelayTicks: 2,
    uncleanLeaderElection: false,
    acks: 'all',
    enableIdempotence: true,
    partitionStrategy: 'key-hash',
    manualPartition: 0,
    lingerTicks: 0,
    batchSizeLimit: 4,
    simSpeed: 1,
    paused: false,
  };

  private flowListeners: FlowCallback[] = [];
  private nextBrokerNum = 0;
  private nextConsumerNum = 0;
  private nextRpcCorrId = 100;
  private nextMetadataOffset = 0;
  private nextProducerSeq = 0;
  private producerId = 'PID-1001';
  private stickyPartitionMap: Map<string, { partitionId: number; count: number }> = new Map();
  private roundRobinMap: Map<string, number> = new Map();
  private producedThisWindow = 0;
  private consumedThisWindow = 0;
  private initialized = false;
  private groupColorIdx = 0;

  constructor() {
    this.ensureBootstrapped();
  }

  ensureBootstrapped() {
    if (this.initialized) return;
    this.initialized = true;
    this.resetCluster(3, 'order-stream', 3, 2);
  }

  resetCluster(
    brokerCount: number = 3,
    defaultTopic: string = 'order-stream',
    defaultPartitions: number = 3,
    defaultRf: number = 2
  ) {
    this.topics.clear();
    this.partitions.clear();
    this.brokers = [];
    this.consumerGroups.clear();
    this.pendingBatches.clear();
    this.narrationLog = [];
    this.rpcLog = [];
    this.kraftMetadataLog = [];
    this.metricsHistory = [];
    this.stickyPartitionMap.clear();
    this.roundRobinMap.clear();

    this.kraftTerm = 1;
    this.tickCount = 0;
    this.nextBrokerNum = 0;
    this.nextConsumerNum = 0;
    this.nextRpcCorrId = 100;
    this.nextMetadataOffset = 0;
    this.nextProducerSeq = 0;
    this.groupColorIdx = 0;
    this.producedThisWindow = 0;
    this.consumedThisWindow = 0;

    for (let i = 0; i < brokerCount; i++) {
      this.createBrokerInternal(i === 0);
    }

    this.logKraft(
      'LeaderChangeRecord',
      `KRaft quorum formed (term ${this.kraftTerm}). ${this.getControllerId()} elected Active Controller.`
    );
    this.narrate('kraft', 'KRaft Quorum Initialized', `${brokerCount} brokers registered; ${this.getControllerId()} is active controller.`);

    const safeRf = Math.min(defaultRf, Math.max(1, brokerCount));
    this.createTopic(defaultTopic, defaultPartitions, safeRf, {
      minInSyncReplicas: Math.min(safeRf, safeRf >= 2 ? 2 : 1),
      cleanupPolicy: 'delete',
      segmentSizeMessages: 8,
      retentionMessages: MAX_MESSAGES_PER_PARTITION_DEFAULT,
    });

    this.createConsumerGroup('analytics-group', defaultTopic, 'cooperative-sticky', 'earliest');
    this.addConsumer('analytics-group');
    this.recordMetricSample();
  }

  // --- Event bus ---
  onFlow(cb: FlowCallback) {
    this.flowListeners.push(cb);
    return () => {
      this.flowListeners = this.flowListeners.filter(l => l !== cb);
    };
  }

  private emitFlow(event: MessageFlowEvent) {
    this.flowListeners.forEach(cb => cb(event));
  }

  // --- Logging helpers ---
  private narrate(
    category: NarrationEntry['category'],
    title: string,
    detail: string
  ) {
    this.narrationLog.unshift({
      id: `nar-${Date.now()}-${Math.random().toString(36).slice(2, 7)}`,
      timestamp: Date.now(),
      category,
      title,
      detail,
    });
    if (this.narrationLog.length > MAX_NARRATION) {
      this.narrationLog.length = MAX_NARRATION;
    }
  }

  private logRpc(
    apiName: RpcLogEntry['apiName'],
    from: string,
    to: string,
    summary: string,
    status: 'OK' | 'ERR' = 'OK',
    latencyMs?: number
  ) {
    const corr = this.nextRpcCorrId++;
    this.rpcLog.unshift({
      id: `rpc-${corr}`,
      timestamp: Date.now(),
      correlationId: corr,
      apiName,
      direction: status === 'ERR' ? 'RES' : 'REQ',
      from,
      to,
      summary,
      status,
      latencyMs: latencyMs ?? Math.max(1, Math.round(Math.random() * 6 + 1)),
    });
    if (this.rpcLog.length > MAX_RPCS) {
      this.rpcLog.length = MAX_RPCS;
    }
  }

  private logKraft(type: KraftMetadataRecord['type'], summary: string) {
    this.kraftMetadataLog.unshift({
      offset: this.nextMetadataOffset++,
      term: this.kraftTerm,
      timestamp: Date.now(),
      type,
      summary,
    });
    if (this.kraftMetadataLog.length > 60) {
      this.kraftMetadataLog.length = 60;
    }
  }

  // --- Broker management ---
  private createBrokerInternal(isController: boolean): BrokerNode {
    const num = this.nextBrokerNum++;
    const broker: BrokerNode = {
      id: `broker-${num}`,
      numericId: num,
      host: `localhost:909${num}`,
      rack: RACKS[num % RACKS.length],
      status: 'online',
      isController,
      cpuLoad: 8 + Math.round(Math.random() * 8),
      networkInRate: 0,
      networkOutRate: 0,
      pageCacheHits: 0,
      pageCacheMisses: 0,
      lastHeartbeat: Date.now(),
      startedAt: Date.now(),
    };
    this.brokers.push(broker);
    this.logKraft('RegisterBrokerRecord', `${broker.id} (${broker.host}, ${broker.rack}) registered.`);
    return broker;
  }

  getControllerId(): string {
    return this.brokers.find(b => b.isController && b.status === 'online')?.id ?? 'none';
  }

  getOnlineBrokers(): BrokerNode[] {
    return this.brokers.filter(b => b.status === 'online');
  }

  getReachableBrokers(): BrokerNode[] {
    return this.brokers.filter(b => b.status !== 'offline');
  }

  addBroker(): BrokerNode {
    const broker = this.createBrokerInternal(false);
    this.logRpc('Metadata', broker.id, this.getControllerId(), `RegisterBroker ${broker.id} (${broker.rack})`);
    this.narrate('broker', `Added ${broker.id}`, `Joined cluster in rack ${broker.rack}. New topics & reassignments can now place replicas here.`);
    return broker;
  }

  killBroker(brokerId: string): boolean {
    const broker = this.brokers.find(b => b.id === brokerId);
    if (!broker || broker.status === 'offline') return false;

    const onlineCount = this.getReachableBrokers().length;
    if (onlineCount <= 1) {
      this.narrate('error', `Cannot stop ${brokerId}`, 'At least 1 broker must stay online in this simulator.');
      return false;
    }

    broker.status = 'offline';
    broker.networkInRate = 0;
    broker.networkOutRate = 0;
    this.logKraft('BrokerStatusRecord', `${brokerId} fenced (heartbeat timeout).`);
    this.narrate('broker', `${brokerId} went OFFLINE`, 'Broker fenced from cluster. Updating ISR and triggering leader elections where needed.');

    // Elect new KRaft controller if this was controller
    if (broker.isController) {
      broker.isController = false;
      this.kraftTerm++;
      const next = this.getOnlineBrokers()[0] ?? this.getReachableBrokers()[0];
      if (next) {
        next.isController = true;
        this.logKraft('LeaderChangeRecord', `KRaft term ${this.kraftTerm}: ${next.id} elected Active Controller.`);
        this.logRpc('RaftVote', next.id, 'quorum', `Won election for term ${this.kraftTerm}`);
        this.narrate('kraft', `Controller re-elected: ${next.id}`, `${brokerId} failed; KRaft quorum advanced to term ${this.kraftTerm}.`);
      }
    }

    // Reassign coordinator if needed
    this.consumerGroups.forEach(group => {
      if (group.coordinatorBrokerId === brokerId) {
        const nextCoord = this.getReachableBrokers()[0];
        if (nextCoord) {
          group.coordinatorBrokerId = nextCoord.id;
          this.narrate('rebalance', `Group coordinator moved`, `${group.id} coordinator migrated to ${nextCoord.id}.`);
        }
      }
    });

    // Shrink ISR and elect leaders for affected partitions
    this.partitions.forEach((partList, topicId) => {
      partList.forEach(partition => {
        const wasInIsr = partition.isrBrokerIds.includes(brokerId);
        partition.isrBrokerIds = partition.isrBrokerIds.filter(id => id !== brokerId);

        if (partition.leaderBrokerId === brokerId) {
          const newLeader = this.electLeader(partition);
          if (newLeader) {
            this.emitFlow({
              id: `elect-${topicId}-${partition.id}-${Date.now()}`,
              type: 'elect',
              topicId,
              partitionId: partition.id,
              sourceBrokerId: brokerId,
              targetBrokerId: newLeader,
              timestamp: Date.now(),
            });
          }
        } else if (wasInIsr) {
          this.updatePartitionHealth(partition);
          this.logKraft(
            'PartitionChangeRecord',
            `${topicId}[P-${partition.id}] ISR shrunk to [${partition.isrBrokerIds.join(', ')}]`
          );
        }
        this.recomputeHighWatermark(partition);
      });
    });

    return true;
  }

  restartBroker(brokerId: string): boolean {
    const broker = this.brokers.find(b => b.id === brokerId);
    if (!broker || broker.status !== 'offline') return false;

    broker.status = 'catching-up';
    broker.startedAt = Date.now();
    broker.lastHeartbeat = Date.now();
    this.logKraft('BrokerStatusRecord', `${brokerId} rejoined — catching up follower replicas.`);
    this.logRpc('Metadata', brokerId, this.getControllerId(), `Broker ${brokerId} recovery fetch`);
    this.narrate('broker', `${brokerId} restarted`, 'Rejoining cluster and fetching missing offsets from leaders before re-entering ISR.');

    let needsCatchUp = false;
    this.partitions.forEach((partList, topicId) => {
      partList.forEach(partition => {
        if (!partition.replicaBrokerIds.includes(brokerId)) return;

        // If partition was offline and this broker holds its replica, bring it back as leader!
        if (partition.leaderBrokerId === null) {
          partition.leaderBrokerId = brokerId;
          partition.leaderEpoch++;
          partition.logEndOffset = partition.replicaLEO[brokerId] ?? partition.logEndOffset;
          if (!partition.isrBrokerIds.includes(brokerId)) {
            partition.isrBrokerIds.push(brokerId);
          }
          this.logKraft('PartitionChangeRecord', `${topicId}[P-${partition.id}] recovered online with leader ${brokerId} (epoch ${partition.leaderEpoch}).`);
          this.narrate('broker', `${topicId}[P-${partition.id}] back ONLINE`, `${brokerId} restored leader availability.`);
        } else {
          const repLeo = partition.replicaLEO[brokerId] ?? partition.baseOffset;
          if (repLeo >= partition.logEndOffset - ISR_LAG_THRESHOLD) {
            if (!partition.isrBrokerIds.includes(brokerId)) partition.isrBrokerIds.push(brokerId);
          } else {
            needsCatchUp = true;
          }
        }
        this.updatePartitionHealth(partition);
        this.recomputeHighWatermark(partition);
      });
    });

    if (!needsCatchUp) {
      broker.status = 'online';
    }
    return true;
  }

  private electLeader(partition: KafkaPartition): string | null {
    // Prefer an online ISR replica
    const onlineIsr = partition.isrBrokerIds.filter(id => {
      const b = this.brokers.find(br => br.id === id);
      return b && b.status !== 'offline';
    });

    if (onlineIsr.length > 0) {
      const newLeader = onlineIsr[0];
      partition.leaderBrokerId = newLeader;
      partition.leaderEpoch++;
      this.updatePartitionHealth(partition);
      this.logKraft(
        'PartitionChangeRecord',
        `${partition.topicId}[P-${partition.id}] leader -> ${newLeader} (epoch ${partition.leaderEpoch}, ISR=[${partition.isrBrokerIds.join(', ')}])`
      );
      this.logRpc('LeaderAndIsr', this.getControllerId(), newLeader, `Promote ${partition.topicId}[P-${partition.id}] epoch ${partition.leaderEpoch}`);
      this.narrate('broker', `Leader elected: ${partition.topicId}[P-${partition.id}]`, `${newLeader} promoted from ISR (epoch ${partition.leaderEpoch}). Zero data loss.`);
      return newLeader;
    }

    // No ISR available: check unclean election
    const onlineReplica = partition.replicaBrokerIds.find(id => {
      const b = this.brokers.find(br => br.id === id);
      return b && b.status !== 'offline';
    });

    if (this.config.uncleanLeaderElection && onlineReplica) {
      const repLeo = partition.replicaLEO[onlineReplica] ?? partition.baseOffset;
      const lostCount = Math.max(0, partition.logEndOffset - repLeo);
      partition.leaderBrokerId = onlineReplica;
      partition.leaderEpoch++;
      partition.isrBrokerIds = [onlineReplica];
      if (lostCount > 0) {
        partition.messages = partition.messages.filter(m => m.offset < repLeo);
        partition.logEndOffset = repLeo;
        partition.highWatermark = Math.min(partition.highWatermark, repLeo);
      }
      this.updatePartitionHealth(partition);
      this.logKraft('PartitionChangeRecord', `UNCLEAN leader ${onlineReplica} for ${partition.topicId}[P-${partition.id}] (lost ${lostCount} msgs)`);
      this.narrate('error', `UNCLEAN Leader Election!`, `${onlineReplica} promoted out-of-ISR on ${partition.topicId}[P-${partition.id}]. ${lostCount} uncommitted records truncated.`);
      return onlineReplica;
    }

    // Partition goes offline!
    partition.leaderBrokerId = null;
    partition.status = 'offline';
    this.logKraft('PartitionChangeRecord', `${partition.topicId}[P-${partition.id}] marked OFFLINE (no online ISR).`);
    this.narrate('error', `${partition.topicId}[P-${partition.id}] OFFLINE`, 'No online in-sync replica exists (try RF >= 2 or restart the failed broker).');
    return null;
  }

  private updatePartitionHealth(partition: KafkaPartition) {
    if (!partition.leaderBrokerId) {
      partition.status = 'offline';
      return;
    }
    const topic = this.topics.get(partition.topicId);
    const targetRf = topic ? Math.min(topic.replicationFactor, partition.replicaBrokerIds.length) : partition.replicaBrokerIds.length;
    if (partition.isrBrokerIds.length < targetRf) {
      partition.status = 'under-replicated';
    } else {
      partition.status = 'online';
    }
  }

  private recomputeHighWatermark(partition: KafkaPartition) {
    if (partition.isrBrokerIds.length === 0) return;
    const minIsrLeo = Math.min(
      ...partition.isrBrokerIds.map(id => partition.replicaLEO[id] ?? partition.baseOffset)
    );
    partition.highWatermark = Math.max(partition.highWatermark, minIsrLeo);
    partition.highWatermark = Math.min(partition.highWatermark, partition.logEndOffset);
  }

  // --- Topic management ---
  createTopic(
    name: string,
    partitionCount: number = 3,
    replicationFactor: number = 2,
    opts?: {
      minInSyncReplicas?: number;
      cleanupPolicy?: CleanupPolicy;
      segmentSizeMessages?: number;
      retentionMessages?: number;
    }
  ): KafkaTopic | null {
    const cleanName = name.trim().toLowerCase().replace(/[^a-z0-9._-]/g, '-');
    if (!cleanName || this.topics.has(cleanName)) return null;

    const online = this.getReachableBrokers();
    if (online.length === 0) return null;

    const safeP = Math.max(1, Math.min(12, Math.floor(partitionCount)));
    const safeRf = Math.max(1, Math.min(online.length, Math.floor(replicationFactor)));
    const minIsr = Math.max(1, Math.min(safeRf, opts?.minInSyncReplicas ?? (safeRf >= 2 ? 2 : 1)));

    const topic: KafkaTopic = {
      id: cleanName,
      name: cleanName,
      partitions: safeP,
      replicationFactor: safeRf,
      minInSyncReplicas: minIsr,
      cleanupPolicy: opts?.cleanupPolicy ?? 'delete',
      segmentSizeMessages: opts?.segmentSizeMessages ?? 8,
      retentionMessages: opts?.retentionMessages ?? MAX_MESSAGES_PER_PARTITION_DEFAULT,
      createdAt: Date.now(),
    };
    this.topics.set(topic.id, topic);

    const topicPartitions: KafkaPartition[] = [];
    for (let p = 0; p < safeP; p++) {
      const replicas: string[] = [];
      for (let r = 0; r < safeRf; r++) {
        replicas.push(online[(p + r) % online.length].id);
      }
      const replicaLEO: Record<string, number> = {};
      replicas.forEach(id => {
        replicaLEO[id] = 0;
      });
      topicPartitions.push({
        id: p,
        topicId: topic.id,
        leaderBrokerId: replicas[0],
        leaderEpoch: 1,
        replicaBrokerIds: replicas,
        isrBrokerIds: [...replicas],
        replicaLEO,
        messages: [],
        baseOffset: 0,
        logEndOffset: 0,
        highWatermark: 0,
        status: 'online',
        segments: [
          {
            id: 0,
            baseOffset: 0,
            endOffset: 0,
            sizeBytes: 0,
            isActive: true,
            createdAt: Date.now(),
            compactedCount: 0,
            indexEntries: [],
          },
        ],
        lastProduceTimestamp: 0,
        lastReplicateTimestamp: 0,
      });
    }

    this.partitions.set(topic.id, topicPartitions);
    this.logKraft('TopicRecord', `Created topic '${cleanName}' (${safeP}P, RF=${safeRf}, min.isr=${minIsr}, policy=${topic.cleanupPolicy}).`);
    this.narrate('kraft', `Topic created: ${cleanName}`, `${safeP} partitions, replication factor ${safeRf}, cleanup policy "${topic.cleanupPolicy}".`);
    return topic;
  }

  expandTopicPartitions(topicId: string, newCount: number): boolean {
    const topic = this.topics.get(topicId);
    const list = this.partitions.get(topicId);
    if (!topic || !list) return false;
    const target = Math.max(topic.partitions, Math.min(12, Math.floor(newCount)));
    if (target <= topic.partitions) return false;

    const online = this.getReachableBrokers();
    if (online.length === 0) return false;

    const oldCount = topic.partitions;
    for (let p = oldCount; p < target; p++) {
      const safeRf = Math.min(topic.replicationFactor, online.length);
      const replicas: string[] = [];
      for (let r = 0; r < safeRf; r++) {
        replicas.push(online[(p + r) % online.length].id);
      }
      const replicaLEO: Record<string, number> = {};
      replicas.forEach(id => { replicaLEO[id] = 0; });
      list.push({
        id: p,
        topicId,
        leaderBrokerId: replicas[0],
        leaderEpoch: 1,
        replicaBrokerIds: replicas,
        isrBrokerIds: [...replicas],
        replicaLEO,
        messages: [],
        baseOffset: 0,
        logEndOffset: 0,
        highWatermark: 0,
        status: 'online',
        segments: [
          {
            id: 0,
            baseOffset: 0,
            endOffset: 0,
            sizeBytes: 0,
            isActive: true,
            createdAt: Date.now(),
            compactedCount: 0,
            indexEntries: [],
          },
        ],
        lastProduceTimestamp: 0,
        lastReplicateTimestamp: 0,
      });
    }

    topic.partitions = target;
    this.logKraft('PartitionRecord', `Expanded '${topicId}' from ${oldCount} to ${target} partitions.`);
    this.narrate(
      'storage',
      `Expanded ${topicId}: ${oldCount} → ${target} partitions`,
      'Warning: hash(key) % N changed! Future messages with existing keys may land on different partitions than historical ones.'
    );

    // Rebalance subscribed consumer groups
    this.consumerGroups.forEach(group => {
      if (group.topicId === topicId) {
        this.triggerRebalance(group, 'topic partition count expanded');
      }
    });

    return true;
  }

  // --- Producer ---
  choosePartition(topicId: string, key: string | null, overrideStrategy?: ClusterConfig['partitionStrategy']): number {
    const list = this.partitions.get(topicId);
    if (!list || list.length === 0) return 0;
    const count = list.length;
    const strategy = overrideStrategy ?? this.config.partitionStrategy;

    if (strategy === 'manual') {
      return Math.max(0, Math.min(count - 1, this.config.manualPartition));
    }

    if (key !== null && key.length > 0 && strategy === 'key-hash') {
      const h = kafkaMurmur2(key);
      return toPositive(h) % count;
    }

    if (strategy === 'round-robin') {
      const prev = this.roundRobinMap.get(topicId) ?? 0;
      this.roundRobinMap.set(topicId, (prev + 1) % count);
      return prev;
    }

    // Sticky partitioner (Kafka 2.4+ default for keyless records)
    const sticky = this.stickyPartitionMap.get(topicId) ?? { partitionId: Math.floor(Math.random() * count), count: 0 };
    if (sticky.count >= this.config.batchSizeLimit || sticky.partitionId >= count) {
      sticky.partitionId = (sticky.partitionId + 1) % count;
      sticky.count = 0;
    }
    sticky.count++;
    this.stickyPartitionMap.set(topicId, sticky);
    return sticky.partitionId;
  }

  produce(
    topicId: string,
    key: string | null,
    value: string,
    opts?: { count?: number; isTombstone?: boolean; overrideAcks?: AcksMode; overrideStrategy?: ClusterConfig['partitionStrategy']; bypassBatch?: boolean }
  ): ProduceResult {
    const count = Math.max(1, opts?.count ?? 1);
    const topic = this.topics.get(topicId);
    const topicPartitions = this.partitions.get(topicId);
    if (!topic || !topicPartitions) {
      return { accepted: 0, rejected: count, buffered: 0, partitionIds: [], error: 'Topic not found' };
    }

    const acks = opts?.overrideAcks ?? this.config.acks;
    const targetPartitions = new Set<number>();
    let accepted = 0;
    let rejected = 0;
    let buffered = 0;
    let lastError: string | undefined;

    for (let i = 0; i < count; i++) {
      const pId = this.choosePartition(topicId, key, opts?.overrideStrategy);
      targetPartitions.add(pId);

      // Buffer in producer accumulator if lingerTicks > 0 and not bypassing
      if (this.config.lingerTicks > 0 && !opts?.bypassBatch && count === 1) {
        const batchKey = `${topicId}:${pId}`;
        let batch = this.pendingBatches.get(batchKey);
        if (!batch) {
          batch = {
            topicId,
            partitionId: pId,
            messages: [],
            createdAtTick: this.tickCount,
            lingerTicks: this.config.lingerTicks,
            maxBatchSize: this.config.batchSizeLimit,
          };
          this.pendingBatches.set(batchKey, batch);
        }
        batch.messages.push({ key, value, isTombstone: opts?.isTombstone });
        buffered++;
        if (batch.messages.length >= batch.maxBatchSize) {
          const flushed = this.flushBatch(batchKey);
          accepted += flushed.accepted;
          rejected += flushed.rejected;
          if (flushed.error) lastError = flushed.error;
        }
        continue;
      }

      const res = this.appendToPartition(topic, topicPartitions[pId], key, value, acks, !!opts?.isTombstone, i < 6);
      if (res.ok) {
        accepted++;
      } else {
        rejected++;
        lastError = res.error;
      }
    }

    if (accepted > 1) {
      this.narrate(
        'produce',
        `Produced batch of ${accepted} → ${topicId}`,
        `Partitions [${Array.from(targetPartitions).map(p => `P-${p}`).join(', ')}], acks=${acks}, key=${key ? `"${key}"` : 'null'}.`
      );
    }

    return { accepted, rejected, buffered, partitionIds: Array.from(targetPartitions), error: lastError };
  }

  flushBatch(batchKey: string): { accepted: number; rejected: number; error?: string } {
    const batch = this.pendingBatches.get(batchKey);
    if (!batch) return { accepted: 0, rejected: 0 };
    this.pendingBatches.delete(batchKey);

    const topic = this.topics.get(batch.topicId);
    const partition = this.partitions.get(batch.topicId)?.[batch.partitionId];
    if (!topic || !partition) return { accepted: 0, rejected: batch.messages.length, error: 'Topic not found' };

    let accepted = 0;
    let rejected = 0;
    let lastError: string | undefined;

    batch.messages.forEach((m, idx) => {
      const r = this.appendToPartition(topic, partition, m.key, m.value, this.config.acks, !!m.isTombstone, idx < 4);
      if (r.ok) accepted++;
      else {
        rejected++;
        lastError = r.error;
      }
    });

    if (accepted > 0) {
      this.narrate(
        'produce',
        `Flushed ProducerBatch (${accepted} msgs) → ${topic.id}[P-${partition.id}]`,
        `linger.ms expired or batch.size reached. Sent in 1 ProduceRequest.`
      );
    }
    return { accepted, rejected, error: lastError };
  }

  private appendToPartition(
    topic: KafkaTopic,
    partition: KafkaPartition,
    key: string | null,
    value: string,
    acks: AcksMode,
    isTombstone: boolean,
    emitVisualFlow: boolean
  ): { ok: boolean; error?: string; message?: KafkaMessage } {
    if (!partition.leaderBrokerId) {
      const err = `LEADER_NOT_AVAILABLE (${topic.id}[P-${partition.id}])`;
      this.logRpc('Produce', this.producerId, 'cluster', err, 'ERR');
      this.narrate('error', `Write rejected: ${topic.id}[P-${partition.id}]`, 'Partition is offline (no leader available).');
      return { ok: false, error: err };
    }

    // acks=all enforces min.insync.replicas!
    if (acks === 'all' && partition.isrBrokerIds.length < topic.minInSyncReplicas) {
      const err = `NOT_ENOUGH_REPLICAS (ISR=${partition.isrBrokerIds.length} < min.isr=${topic.minInSyncReplicas})`;
      this.logRpc('Produce', this.producerId, partition.leaderBrokerId, err, 'ERR');
      this.narrate(
        'error',
        `NOT_ENOUGH_REPLICAS on ${topic.id}[P-${partition.id}]`,
        `acks=all requires ${topic.minInSyncReplicas} in-sync replicas, but only ${partition.isrBrokerIds.length} online.`
      );
      return { ok: false, error: err };
    }

    const leaderBroker = this.brokers.find(b => b.id === partition.leaderBrokerId);
    const seq = this.nextProducerSeq++;
    const sizeBytes = Math.max(48, (key?.length ?? 0) + (isTombstone ? 0 : value.length) + 42);
    const offset = partition.logEndOffset;
    const message: KafkaMessage = {
      id: `msg-${this.tickCount}-${offset}-${Math.random().toString(36).slice(2, 6)}`,
      key,
      value: isTombstone ? '' : value,
      isTombstone,
      offset,
      timestamp: Date.now(),
      partitionId: partition.id,
      topic: topic.id,
      producerId: this.config.enableIdempotence ? this.producerId : 'anon-prod',
      sequenceNumber: seq,
      acks,
      sizeBytes,
    };

    partition.messages.push(message);
    partition.logEndOffset = offset + 1;
    partition.replicaLEO[partition.leaderBrokerId] = partition.logEndOffset;
    partition.lastProduceTimestamp = Date.now();
    this.producedThisWindow++;

    // Update segment metadata
    let activeSeg = partition.segments[partition.segments.length - 1];
    if (!activeSeg || activeSeg.endOffset - activeSeg.baseOffset >= topic.segmentSizeMessages) {
      if (activeSeg) activeSeg.isActive = false;
      activeSeg = {
        id: (activeSeg?.id ?? -1) + 1,
        baseOffset: offset,
        endOffset: offset,
        sizeBytes: 0,
        isActive: true,
        createdAt: Date.now(),
        compactedCount: 0,
        indexEntries: [],
      };
      partition.segments.push(activeSeg);
      if (partition.segments.length > 16) {
        partition.segments.shift();
      }
    }
    const prevBytes = activeSeg.sizeBytes;
    activeSeg.sizeBytes += sizeBytes;
    activeSeg.endOffset = offset + 1;
    // Sparse .index entry every 2 messages
    if ((offset - activeSeg.baseOffset) % 2 === 0) {
      activeSeg.indexEntries.push({ offset, bytePosition: prevBytes, timestamp: message.timestamp });
    }

    // Apply retention eviction if exceeded
    this.enforceRetention(topic, partition);

    // If replication delay is 0 or single replica, immediately advance HW
    if (this.config.replicationDelayTicks === 0) {
      partition.replicaBrokerIds.forEach(rId => {
        const b = this.brokers.find(br => br.id === rId);
        if (b && b.status !== 'offline') {
          partition.replicaLEO[rId] = partition.logEndOffset;
        }
      });
    }
    this.recomputeHighWatermark(partition);

    if (leaderBroker) {
      leaderBroker.networkInRate += sizeBytes;
      leaderBroker.pageCacheMisses += 0; // Writes go straight to OS Page Cache
      leaderBroker.cpuLoad = Math.min(98, Math.round(leaderBroker.cpuLoad + 1.5));
    }

    this.logRpc(
      'Produce',
      this.producerId,
      partition.leaderBrokerId,
      `${topic.id}[P-${partition.id}] @${offset} acks=${acks}${key ? ` key=${key}` : ''}`
    );

    if (emitVisualFlow) {
      this.emitFlow({
        id: message.id,
        type: 'produce',
        topicId: topic.id,
        partitionId: partition.id,
        targetBrokerId: partition.leaderBrokerId,
        label: key ?? `P-${partition.id}`,
        timestamp: Date.now(),
      });
    }

    return { ok: true, message };
  }

  private enforceRetention(topic: KafkaTopic, partition: KafkaPartition) {
    while (partition.messages.length > topic.retentionMessages) {
      const removed = partition.messages.shift();
      if (removed) {
        partition.baseOffset = removed.offset + 1;
      }
    }
  }

  compactPartition(topicId: string, partitionId: number): number {
    const partition = this.partitions.get(topicId)?.[partitionId];
    if (!partition) return 0;

    // Only compact messages outside the active segment tail (simulate real log cleaner)
    const latestOffsetByKey = new Map<string, number>();
    const activeSegBase = partition.segments[partition.segments.length - 1]?.baseOffset ?? partition.logEndOffset;

    for (const msg of partition.messages) {
      if (msg.key !== null) {
        latestOffsetByKey.set(msg.key, msg.offset);
      }
    }

    let removedCount = 0;
    const kept: KafkaMessage[] = [];
    for (const msg of partition.messages) {
      if (msg.offset >= activeSegBase || msg.key === null) {
        kept.push(msg);
        continue;
      }
      const latest = latestOffsetByKey.get(msg.key);
      if (latest !== undefined && msg.offset < latest) {
        removedCount++;
        continue;
      }
      if (msg.isTombstone && msg.offset < activeSegBase) {
        removedCount++;
        continue;
      }
      kept.push(msg);
    }

    partition.messages = kept;
    if (removedCount > 0) {
      const activeSeg = partition.segments[0];
      if (activeSeg) activeSeg.compactedCount += removedCount;
      this.narrate(
        'storage',
        `Compacted ${topicId}[P-${partitionId}]`,
        `Removed ${removedCount} superseded records (kept latest value per key).`
      );
    }
    return removedCount;
  }

  // --- Consumer Groups ---
  createConsumerGroup(
    groupId: string,
    topicId: string,
    rebalanceStrategy: RebalanceStrategy = 'cooperative-sticky',
    autoOffsetReset: AutoOffsetReset = 'earliest'
  ): ConsumerGroup | null {
    const cleanId = groupId.trim().toLowerCase().replace(/[^a-z0-9._-]/g, '-');
    if (!cleanId || this.consumerGroups.has(cleanId)) return null;
    const topic = this.topics.get(topicId);
    const list = this.partitions.get(topicId);
    if (!topic || !list) return null;

    const online = this.getReachableBrokers();
    const coord = online[this.consumerGroups.size % online.length]?.id ?? 'broker-0';

    const committedOffsets: Record<number, number> = {};
    const livePositions: Record<number, number> = {};
    list.forEach(p => {
      const start = autoOffsetReset === 'latest' ? p.highWatermark : p.baseOffset;
      committedOffsets[p.id] = start;
      livePositions[p.id] = start;
    });

    const group: ConsumerGroup = {
      id: cleanId,
      topicId,
      members: [],
      coordinatorBrokerId: coord,
      rebalanceStrategy,
      autoOffsetReset,
      autoCommit: true,
      state: 'Empty',
      generationId: 0,
      rebalanceTicksLeft: 0,
      committedOffsets,
      livePositions,
      color: GROUP_COLORS[this.groupColorIdx++ % GROUP_COLORS.length],
    };
    this.consumerGroups.set(cleanId, group);
    this.logRpc('FindCoordinator', cleanId, coord, `Coordinator for group '${cleanId}'`);
    this.narrate('rebalance', `Group created: ${cleanId}`, `Subscribed to ${topicId} (reset=${autoOffsetReset}, coordinator=${coord}).`);
    return group;
  }

  addConsumer(groupId: string, customId?: string): ConsumerGroupMember | null {
    const group = this.consumerGroups.get(groupId);
    if (!group) return null;
    const member: ConsumerGroupMember = {
      id: customId ?? `consumer-${this.nextConsumerNum++}`,
      assignedPartitions: [],
      pausedPartitions: [],
      status: 'active',
      lastProcessedTimestamp: 0,
      lastHeartbeatTimestamp: Date.now(),
      recordsConsumed: 0,
      maxPollRecords: 1,
      inFlightFetched: 0,
    };
    group.members.push(member);
    this.logRpc('JoinGroup', member.id, group.coordinatorBrokerId, `Join '${groupId}'`);
    this.triggerRebalance(group, `${member.id} joined group`);
    return member;
  }

  removeConsumer(groupId: string, consumerId: string) {
    const group = this.consumerGroups.get(groupId);
    if (!group) return;
    group.members = group.members.filter(m => m.id !== consumerId);
    if (group.members.length === 0) {
      group.state = 'Empty';
      this.narrate('rebalance', `Group ${groupId} is Empty`, 'No consumers left. Committed offsets remain saved in __consumer_offsets.');
      return;
    }
    this.triggerRebalance(group, `${consumerId} left group`);
  }

  setGroupStrategy(groupId: string, strategy: RebalanceStrategy) {
    const group = this.consumerGroups.get(groupId);
    if (!group) return;
    group.rebalanceStrategy = strategy;
    this.triggerRebalance(group, `strategy changed to ${strategy}`);
  }

  toggleConsumerPause(groupId: string, consumerId: string) {
    const group = this.consumerGroups.get(groupId);
    const member = group?.members.find(m => m.id === consumerId);
    if (!member) return;
    member.status = member.status === 'paused' ? 'active' : 'paused';
    this.narrate('consume', `${consumerId} ${member.status}`, `Manual pause/resume toggled inside ${groupId}.`);
  }

  toggleAllConsumersPause(groupId: string, pause: boolean) {
    const group = this.consumerGroups.get(groupId);
    if (!group) return;
    group.members.forEach(m => {
      if (m.assignedPartitions.length > 0) {
        m.status = pause ? 'paused' : 'active';
      }
    });
    this.narrate('consume', `${groupId} ${pause ? 'paused' : 'resumed'}`, pause ? 'Polling stopped — watch consumer lag grow.' : 'Polling resumed.');
  }

  seekGroupOffsets(groupId: string, target: 'earliest' | 'latest' | number, partitionId?: number) {
    const group = this.consumerGroups.get(groupId);
    const topicPartitions = group ? this.partitions.get(group.topicId) : null;
    if (!group || !topicPartitions) return;

    topicPartitions.forEach(p => {
      if (partitionId !== undefined && p.id !== partitionId) return;
      const offset =
        target === 'earliest'
          ? p.baseOffset
          : target === 'latest'
            ? p.highWatermark
            : Math.max(p.baseOffset, Math.min(p.highWatermark, target));
      group.committedOffsets[p.id] = offset;
      group.livePositions[p.id] = offset;
    });
    this.logRpc('OffsetCommit', groupId, group.coordinatorBrokerId, `Seek ${partitionId !== undefined ? `P-${partitionId}` : 'ALL'} → ${target}`);
    this.narrate('storage', `Offsets rewound: ${groupId}`, `Set ${partitionId !== undefined ? `P-${partitionId}` : 'all partitions'} to ${target}.`);
  }

  commitGroupOffsets(groupId: string) {
    const group = this.consumerGroups.get(groupId);
    if (!group) return;
    Object.keys(group.livePositions).forEach(k => {
      const pId = Number(k);
      group.committedOffsets[pId] = group.livePositions[pId];
    });
    this.logRpc('OffsetCommit', groupId, group.coordinatorBrokerId, `Manual commit for ${group.topicId}`);
    this.narrate('consume', `Manual OffsetCommit: ${groupId}`, 'Saved live fetch positions to __consumer_offsets.');
  }

  triggerRebalance(group: ConsumerGroup, reason: string) {
    const topic = this.topics.get(group.topicId);
    if (!topic) return;
    group.generationId++;
    group.state = 'PreparingRebalance';
    group.rebalanceTicksLeft = group.rebalanceStrategy === 'cooperative-sticky' ? 1 : 3;

    const memberCount = group.members.length;
    if (memberCount === 0) {
      group.state = 'Empty';
      return;
    }

    const oldAssignments = new Map<string, number[]>(group.members.map(m => [m.id, [...m.assignedPartitions]]));
    group.members.forEach(m => {
      m.assignedPartitions = [];
      if (m.status !== 'paused') m.status = 'rebalancing';
    });

    const pCount = topic.partitions;
    if (group.rebalanceStrategy === 'range') {
      const perMember = Math.floor(pCount / memberCount);
      const extra = pCount % memberCount;
      let cursor = 0;
      group.members.forEach((m, idx) => {
        const take = perMember + (idx < extra ? 1 : 0);
        for (let k = 0; k < take; k++) m.assignedPartitions.push(cursor++);
      });
    } else if (group.rebalanceStrategy === 'cooperative-sticky') {
      // Preserve as many existing assignments as possible, then balance
      const maxPer = Math.ceil(pCount / memberCount);
      const assigned = new Set<number>();
      group.members.forEach(m => {
        const prev = oldAssignments.get(m.id) ?? [];
        prev.forEach(pId => {
          if (pId < pCount && !assigned.has(pId) && m.assignedPartitions.length < maxPer) {
            m.assignedPartitions.push(pId);
            assigned.add(pId);
          }
        });
      });
      for (let p = 0; p < pCount; p++) {
        if (assigned.has(p)) continue;
        const least = [...group.members].sort((a, b) => a.assignedPartitions.length - b.assignedPartitions.length)[0];
        least.assignedPartitions.push(p);
      }
      group.members.forEach(m => m.assignedPartitions.sort((a, b) => a - b));
    } else {
      // Round-robin
      for (let p = 0; p < pCount; p++) {
        group.members[p % memberCount].assignedPartitions.push(p);
      }
    }

    this.logRpc('SyncGroup', group.members[0].id, group.coordinatorBrokerId, `Gen ${group.generationId} (${group.rebalanceStrategy}): ${reason}`);
    this.narrate(
      'rebalance',
      `Rebalance Gen ${group.generationId} (${group.id})`,
      `${reason}. Strategy=${group.rebalanceStrategy} (${group.rebalanceStrategy === 'cooperative-sticky' ? 'minimal pause' : 'stop-the-world'}).`
    );
    this.emitFlow({
      id: `rebal-${group.id}-${group.generationId}`,
      type: 'rebalance',
      topicId: group.topicId,
      partitionId: 0,
      consumerGroupId: group.id,
      timestamp: Date.now(),
    });
  }

  pollGroupOnce(groupId: string, manualLimit?: number): number {
    const group = this.consumerGroups.get(groupId);
    if (!group || group.members.length === 0) return 0;
    const topicPartitions = this.partitions.get(group.topicId);
    if (!topicPartitions) return 0;

    let totalFetched = 0;
    group.members.forEach(member => {
      if (member.status === 'paused' || member.status === 'rebalancing') return;
      if (member.assignedPartitions.length === 0) {
        member.status = 'idle';
        return;
      }

      const maxRecords = manualLimit ?? member.maxPollRecords;
      let memberRead = 0;

      for (const pId of member.assignedPartitions) {
        const partition = topicPartitions[pId];
        if (!partition || !partition.leaderBrokerId) continue;
        const pos = group.livePositions[pId] ?? partition.baseOffset;
        if (pos < partition.highWatermark) {
          const readCount = Math.min(maxRecords, partition.highWatermark - pos);
          group.livePositions[pId] = pos + readCount;
          if (group.autoCommit) {
            group.committedOffsets[pId] = group.livePositions[pId];
          }
          member.recordsConsumed += readCount;
          member.lastProcessedTimestamp = Date.now();
          memberRead += readCount;
          totalFetched += readCount;
          this.consumedThisWindow += readCount;

          const broker = this.brokers.find(b => b.id === partition.leaderBrokerId);
          if (broker) {
            broker.pageCacheHits += readCount;
            broker.networkOutRate += readCount * 96;
          }

          this.emitFlow({
            id: `cons-${groupId}-${pId}-${pos}-${Date.now()}`,
            type: 'consume',
            topicId: group.topicId,
            partitionId: pId,
            sourceBrokerId: partition.leaderBrokerId,
            consumerGroupId: groupId,
            consumerId: member.id,
            label: `@${pos}`,
            timestamp: Date.now(),
          });

          this.logRpc(
            'Fetch',
            member.id,
            partition.leaderBrokerId,
            `${group.topicId}[P-${pId}] offset=${pos} (+${readCount})`
          );
        }
      }
      member.inFlightFetched = memberRead;
      member.status = 'active';
    });

    return totalFetched;
  }

  // --- Engine tick ---
  step(forceEvenIfPaused = false) {
    if (this.config.paused && !forceEvenIfPaused) return;
    this.tickCount++;

    // 1. Flush expired producer batches (linger.ms)
    for (const [key, batch] of this.pendingBatches.entries()) {
      if (this.tickCount - batch.createdAtTick >= batch.lingerTicks) {
        this.flushBatch(key);
      }
    }

    // 2. Decay broker metrics slightly for realism
    this.brokers.forEach(b => {
      if (b.status === 'offline') {
        b.cpuLoad = 0;
        return;
      }
      b.cpuLoad = Math.max(6, Math.round(b.cpuLoad * 0.88 + 1));
      b.networkInRate = Math.max(0, Math.round(b.networkInRate * 0.65));
      b.networkOutRate = Math.max(0, Math.round(b.networkOutRate * 0.65));
      b.lastHeartbeat = Date.now();
    });

    // 3. Replicate Leader -> Follower replicas
    const shouldReplicate =
      this.config.replicationDelayTicks <= 1 || this.tickCount % this.config.replicationDelayTicks === 0;

    if (shouldReplicate) {
      this.partitions.forEach((partList, topicId) => {
        partList.forEach(partition => {
          if (!partition.leaderBrokerId) return;
          const leaderLeo = partition.logEndOffset;
          let replicatedAny = false;

          partition.replicaBrokerIds.forEach(rId => {
            if (rId === partition.leaderBrokerId) return;
            const broker = this.brokers.find(br => br.id === rId);
            if (!broker || broker.status === 'offline') return;

            const currentLeo = partition.replicaLEO[rId] ?? partition.baseOffset;
            if (currentLeo < leaderLeo) {
              const catchupStep = broker.status === 'catching-up' ? 2 : 1;
              const nextLeo = Math.min(leaderLeo, currentLeo + catchupStep);
              partition.replicaLEO[rId] = nextLeo;
              partition.lastReplicateTimestamp = Date.now();
              replicatedAny = true;

              if (leaderLeo - nextLeo <= ISR_LAG_THRESHOLD && !partition.isrBrokerIds.includes(rId)) {
                partition.isrBrokerIds.push(rId);
                this.logKraft('PartitionChangeRecord', `${topicId}[P-${partition.id}] ${rId} rejoined ISR.`);
                this.narrate('replicate', `${rId} rejoined ISR`, `Follower caught up on ${topicId}[P-${partition.id}] (LEO ${nextLeo}/${leaderLeo}).`);
              }

              this.emitFlow({
                id: `rep-${topicId}-${partition.id}-${rId}-${this.tickCount}`,
                type: 'replicate',
                topicId,
                partitionId: partition.id,
                sourceBrokerId: partition.leaderBrokerId ?? undefined,
                targetBrokerId: rId,
                timestamp: Date.now(),
              });
            }
          });

          if (replicatedAny) {
            this.recomputeHighWatermark(partition);
            this.updatePartitionHealth(partition);
          }
        });
      });

      // Transition catching-up brokers back to online once all replicas synced
      this.brokers.forEach(b => {
        if (b.status !== 'catching-up') return;
        let stillLagging = false;
        this.partitions.forEach(partList => {
          partList.forEach(p => {
            if (!p.leaderBrokerId || !p.replicaBrokerIds.includes(b.id)) return;
            if ((p.replicaLEO[b.id] ?? 0) < p.logEndOffset) stillLagging = true;
          });
        });
        if (!stillLagging) {
          b.status = 'online';
          this.narrate('broker', `${b.id} fully ONLINE`, 'All follower replicas caught up with leaders.');
        }
      });
    }

    // 4. Process consumer group rebalances & polling
    this.consumerGroups.forEach(group => {
      if (group.state === 'PreparingRebalance') {
        group.rebalanceTicksLeft--;
        if (group.rebalanceTicksLeft <= 0) {
          group.state = 'Stable';
          group.members.forEach(m => {
            if (m.status === 'rebalancing') {
              m.status = m.assignedPartitions.length === 0 ? 'idle' : 'active';
            }
          });
        }
        return;
      }
      if (group.state === 'Stable') {
        this.pollGroupOnce(group.id);
      }
    });

    // 5. Occasional Raft heartbeat RPC for KRaft visibility
    if (this.tickCount % 5 === 0) {
      const ctrl = this.getControllerId();
      if (ctrl !== 'none') {
        this.logRpc('RaftAppend', ctrl, 'quorum', `Heartbeat term=${this.kraftTerm} metadataOffset=${this.nextMetadataOffset}`);
      }
    }

    // 6. Snapshot metrics
    if (this.tickCount % 2 === 0) {
      this.recordMetricSample();
    }
  }

  private recordMetricSample() {
    let totalLag = 0;
    this.consumerGroups.forEach(g => {
      totalLag += this.getLag(g.topicId, g.id);
    });
    const underRep = this.getUnderReplicatedCount();
    this.metricsHistory.push({
      tick: this.tickCount,
      produced: this.producedThisWindow,
      consumed: this.consumedThisWindow,
      lag: totalLag,
      underReplicated: underRep,
    });
    if (this.metricsHistory.length > MAX_METRICS) {
      this.metricsHistory.shift();
    }
    this.producedThisWindow = 0;
    this.consumedThisWindow = 0;
  }

  // --- Queries ---
  getLag(topicId: string, groupId: string): number {
    const group = this.consumerGroups.get(groupId);
    const topicPartitions = this.partitions.get(topicId);
    if (!group || !topicPartitions) return 0;

    return topicPartitions.reduce((acc, p) => {
      const committed = group.committedOffsets[p.id] ?? p.baseOffset;
      return acc + Math.max(0, p.highWatermark - committed);
    }, 0);
  }

  getTotalMessages(topicId?: string): number {
    let sum = 0;
    this.partitions.forEach((list, tId) => {
      if (topicId && tId !== topicId) return;
      list.forEach(p => {
        sum += p.logEndOffset;
      });
    });
    return sum;
  }

  getUnderReplicatedCount(): number {
    let count = 0;
    this.partitions.forEach(list => {
      list.forEach(p => {
        if (p.status === 'under-replicated' || p.status === 'offline') count++;
      });
    });
    return count;
  }

  getOfflinePartitionCount(): number {
    let count = 0;
    this.partitions.forEach(list => {
      list.forEach(p => {
        if (p.status === 'offline') count++;
      });
    });
    return count;
  }

  getReplicasForBroker(brokerId: string, filterTopicId?: string): { topicId: string; partition: KafkaPartition; isLeader: boolean }[] {
    const result: { topicId: string; partition: KafkaPartition; isLeader: boolean }[] = [];
    this.partitions.forEach((list, topicId) => {
      if (filterTopicId && topicId !== filterTopicId) return;
      list.forEach(p => {
        if (p.replicaBrokerIds.includes(brokerId)) {
          result.push({
            topicId,
            partition: p,
            isLeader: p.leaderBrokerId === brokerId,
          });
        }
      });
    });
    return result.sort((a, b) => Number(b.isLeader) - Number(a.isLeader) || a.partition.id - b.partition.id);
  }

  getGroupsForTopic(topicId: string): ConsumerGroup[] {
    const groups: ConsumerGroup[] = [];
    this.consumerGroups.forEach(g => {
      if (g.topicId === topicId) groups.push(g);
    });
    return groups;
  }

  getPipelineSnapshot(): PipelineStageSnapshot[] {
    const pendingMsgs = Array.from(this.pendingBatches.values()).reduce((a, b) => a + b.messages.length, 0);
    const totalCacheHits = this.brokers.reduce((a, b) => a + b.pageCacheHits, 0);
    let uncommittedCount = 0;
    let totalSegs = 0;
    this.partitions.forEach(list => {
      list.forEach(p => {
        uncommittedCount += Math.max(0, p.logEndOffset - p.highWatermark);
        totalSegs += p.segments.length;
      });
    });
    const activeConsumers = Array.from(this.consumerGroups.values()).reduce(
      (a, g) => a + g.members.filter(m => m.status === 'active').length,
      0
    );

    return [
      {
        stage: 'socket',
        label: 'SocketServer',
        sublabel: 'NIO Acceptor',
        activeCount: this.getReachableBrokers().length,
        detail: 'Accepts TCP connections on port 909x and hands sockets round-robin to Processor threads.',
      },
      {
        stage: 'processor',
        label: 'Network Threads',
        sublabel: 'Processor Pool',
        activeCount: Math.max(1, pendingMsgs > 0 ? 3 : 1),
        detail: 'Reads framed binary Produce/Fetch/Metadata requests without blocking disk I/O.',
      },
      {
        stage: 'channel',
        label: 'RequestChannel',
        sublabel: 'Bounded Queue',
        activeCount: pendingMsgs,
        detail: 'Decouples network threads from disk threads so slow writes do not freeze heartbeats.',
      },
      {
        stage: 'handler',
        label: 'I/O Handler Pool',
        sublabel: 'KafkaApis',
        activeCount: Math.min(8, this.rpcLog.slice(0, 6).length),
        detail: 'Appends Produce batches to partition leaders, updates offsets, and serves Fetch requests.',
      },
      {
        stage: 'purgatory',
        label: 'RequestPurgatory',
        sublabel: 'Delayed Ops',
        activeCount: uncommittedCount,
        detail: 'Holds acks=all ProduceRequests until all ISR followers catch up to advance High Watermark.',
      },
      {
        stage: 'pagecache',
        label: 'OS Page Cache',
        sublabel: 'Zero-Copy sendfile()',
        activeCount: totalCacheHits,
        detail: 'Transfers bytes directly from kernel page cache to consumer socket — bypassing JVM heap copy.',
      },
      {
        stage: 'disk',
        label: 'Log Segments',
        sublabel: '.log / .index / .timeindex',
        activeCount: totalSegs,
        detail: `Sequential append-only disk segments across ${activeConsumers} active consumers.`,
      },
    ];
  }

  // --- Scenario Runner ---
  runScenarioAction(actionKey: string): { focusTopic?: string; inspectPartition?: { topicId: string; partitionId: number }; switchMode?: 'overview' | 'internals'; switchInternalsTab?: 'kraft' | 'storage' | 'pipeline' | 'protocol' } {
    switch (actionKey) {
      case 'keys:setup':
        this.resetCluster(3, 'order-stream', 3, 2);
        this.config.partitionStrategy = 'key-hash';
        this.config.replicationDelayTicks = 1;
        this.config.paused = false;
        return { focusTopic: 'order-stream', switchMode: 'overview' };
      case 'keys:keyless':
        this.produce('order-stream', null, '{"type":"browse","item":"shoe"}', { count: 6, overrideStrategy: 'sticky' });
        return { focusTopic: 'order-stream' };
      case 'keys:keyed': {
        const res = this.produce('order-stream', 'user_42', '{"type":"order_step","user":"user_42"}', { count: 5, overrideStrategy: 'key-hash' });
        return { focusTopic: 'order-stream', inspectPartition: res.partitionIds[0] !== undefined ? { topicId: 'order-stream', partitionId: res.partitionIds[0] } : undefined };
      }
      case 'keys:inspect': {
        const pId = toPositive(kafkaMurmur2('user_42')) % (this.topics.get('order-stream')?.partitions ?? 3);
        return { inspectPartition: { topicId: 'order-stream', partitionId: pId } };
      }

      case 'fanout:setup':
        this.resetCluster(3, 'order-stream', 6, 2);
        this.createConsumerGroup('billing-group', 'order-stream', 'range', 'earliest');
        this.addConsumer('billing-group');
        this.config.paused = false;
        return { focusTopic: 'order-stream', switchMode: 'overview' };
      case 'fanout:produce':
        this.produce('order-stream', null, '{"event":"checkout","amount":79}', { count: 12, overrideStrategy: 'round-robin' });
        return { focusTopic: 'order-stream' };
      case 'fanout:scale':
        for (let i = 0; i < 3; i++) this.addConsumer('analytics-group');
        return { focusTopic: 'order-stream' };
      case 'fanout:idle':
        for (let i = 0; i < 3; i++) this.addConsumer('analytics-group');
        return { focusTopic: 'order-stream' };

      case 'failover:setup':
        this.resetCluster(3, 'order-stream', 3, 2);
        this.config.acks = '1';
        this.config.replicationDelayTicks = 1;
        this.produce('order-stream', null, '{"order":"seeded"}', { count: 9, overrideStrategy: 'round-robin' });
        for (let i = 0; i < 4; i++) this.step(true);
        return { focusTopic: 'order-stream', switchMode: 'overview' };
      case 'failover:kill':
        this.killBroker('broker-0');
        return { focusTopic: 'order-stream' };
      case 'failover:write':
        this.produce('order-stream', null, '{"order":"during-outage"}', { count: 6, overrideStrategy: 'round-robin' });
        return { focusTopic: 'order-stream' };
      case 'failover:restart':
        this.restartBroker('broker-0');
        return { focusTopic: 'order-stream' };

      case 'hot:setup':
        this.resetCluster(3, 'order-stream', 3, 2);
        this.addConsumer('analytics-group');
        this.addConsumer('analytics-group');
        return { focusTopic: 'order-stream', switchMode: 'overview' };
      case 'hot:flood':
        this.toggleAllConsumersPause('analytics-group', true);
        this.produce('order-stream', 'vip_store', '{"flash_sale":true,"sku":"TV-99"}', { count: 30, overrideStrategy: 'key-hash' });
        return { focusTopic: 'order-stream' };
      case 'hot:resume':
        this.toggleAllConsumersPause('analytics-group', false);
        return { focusTopic: 'order-stream' };

      case 'replay:setup':
        this.resetCluster(3, 'order-stream', 3, 2);
        this.config.replicationDelayTicks = 1;
        this.produce('order-stream', null, '{"order":"history_item"}', { count: 10, overrideStrategy: 'round-robin' });
        for (let i = 0; i < 12; i++) this.step(true);
        return { focusTopic: 'order-stream', switchMode: 'overview' };
      case 'replay:rewind':
        this.seekGroupOffsets('analytics-group', 'earliest');
        return { focusTopic: 'order-stream' };
      case 'replay:inspect':
        return { inspectPartition: { topicId: 'order-stream', partitionId: 0 } };

      case 'acks:setup':
        this.resetCluster(3, 'payments-ledger', 3, 3);
        this.config.acks = 'all';
        this.config.replicationDelayTicks = 1;
        this.produce('payments-ledger', 'acct_1', '{"usd":250}', { count: 3 });
        return { focusTopic: 'payments-ledger', switchMode: 'overview' };
      case 'acks:kill1':
        this.killBroker('broker-1');
        return { focusTopic: 'payments-ledger' };
      case 'acks:kill2':
        this.killBroker('broker-2');
        return { focusTopic: 'payments-ledger' };
      case 'acks:try':
        this.produce('payments-ledger', 'acct_1', '{"usd":999,"risk":"high"}', { count: 1, overrideAcks: 'all' });
        return { focusTopic: 'payments-ledger' };
      default:
        return {};
    }
  }
}

export const simulator = new KafkaSimulator();
