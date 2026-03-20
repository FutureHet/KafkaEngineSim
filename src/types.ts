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
    brokerId: string;
    messages: KafkaMessage[];
    logEndOffset: number;
    highWatermark: number;
    isLeader: boolean;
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
