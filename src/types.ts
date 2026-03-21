export interface KafkaMessage {
    id: string;
    key: string | null;
    value: string;
    offset: number;
    timestamp: number;
    partitionId: number;
    topic: string;
}

export interface KafkaPartition {
    id: number;
    topicId: string;
    leadBrokerId: string;       // The broker that is leader for this partition
    replicaBrokerIds: string[]; // All brokers that host a replica
    messages: KafkaMessage[];
    logEndOffset: number;
    highWatermark: number;
}

export interface KafkaTopic {
    id: string;
    name: string;
    partitions: number;
    replicationFactor: number;
}

export interface ConsumerGroupMember {
    id: string;
    assignedPartitions: number[];
    currentOffset: number;
    lastProcessedTimestamp: number;
}

export interface ConsumerGroup {
    id: string;
    topicId: string;
    members: ConsumerGroupMember[];
}

export interface BrokerNode {
    id: string;
    host: string;
    status: 'online' | 'offline' | 'rebalancing';
    isController: boolean;
}

// Tracks a single message animation event
export interface MessageFlowEvent {
    id: string;
    type: 'produce' | 'consume';
    brokerId: string;
    partitionId: number;
    consumerId?: string;
    timestamp: number;
}
