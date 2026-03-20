import {
    KafkaMessage,
    KafkaPartition,
    KafkaTopic,
    BrokerNode,
    ConsumerGroup,
    ConsumerGroupMember
} from '../types';

export class KafkaSimulator {
    topics: Map<string, KafkaTopic> = new Map();
    partitions: Map<string, KafkaPartition[]> = new Map();
    brokers: BrokerNode[] = [];
    consumerGroups: Map<string, ConsumerGroup> = new Map();

    constructor(brokerCount: number = 3) {
        this.initializeBrokers(brokerCount);
    }

    private initializeBrokers(count: number) {
        for (let i = 0; i < count; i++) {
            this.brokers.push({
                id: `broker-${i}`,
                host: `localhost:909${i}`,
                status: 'online',
                isController: i === 0
            });
        }
    }

    createTopic(name: string, partitionCount: number = 3, replicationFactor: number = 1) {
        const topic: KafkaTopic = {
            id: name,
            name,
            partitions: partitionCount,
            replicationFactor
        };
        this.topics.set(topic.id, topic);

        const topicPartitions: KafkaPartition[] = [];
        for (let i = 0; i < partitionCount; i++) {
            topicPartitions.push({
                id: i,
                topicId: topic.id,
                brokerId: this.brokers[i % this.brokers.length].id, // Simple assignment
                messages: [],
                logEndOffset: 0,
                highWatermark: 0,
                isLeader: true
            });
        }
        this.partitions.set(topic.id, topicPartitions);
        return topic;
    }

    produce(topicId: string, key: string | null, value: string): KafkaMessage | null {
        const topicPartitions = this.partitions.get(topicId);
        if (!topicPartitions) return null;

        // Partitioning Strategy 
        let partitionId = 0;
        if (key) {
            // Simple hash for partitioning
            let hash = 0;
            for (let i = 0; i < key.length; i++) {
                hash = ((hash << 5) - hash) + key.charCodeAt(i);
                hash |= 0;
            }
            partitionId = Math.abs(hash) % topicPartitions.length;
        } else {
            // Round-robin approximation for null keys
            const random = Math.floor(Math.random() * topicPartitions.length);
            partitionId = random;
        }

        const partition = topicPartitions[partitionId];
        const message: KafkaMessage = {
            id: `msg-${Date.now()}-${Math.random().toString(36).substr(2, 9)}`,
            key,
            value,
            offset: partition.messages.length,
            timestamp: Date.now(),
            partitionId,
            topic: topicId
        };

        partition.messages.push(message);
        partition.logEndOffset = partition.messages.length;
        partition.highWatermark = partition.messages.length; // Simplified for basic sim

        return message;
    }

    getLag(topicId: string, groupId: string): number {
        const group = this.consumerGroups.get(groupId);
        const topicPartitions = this.partitions.get(topicId);
        if (!group || !topicPartitions) return 0;

        let totalLag = 0;
        group.members.forEach(member => {
            member.assignedPartitions.forEach(pId => {
                const partition = topicPartitions[pId];
                const lag = partition.logEndOffset - member.currentOffset;
                totalLag += Math.max(0, lag);
            });
        });
        return totalLag;
    }

    addConsumer(groupId: string, consumerId: string, topicId: string) {
        let group = this.consumerGroups.get(groupId);
        if (!group) {
            group = { id: groupId, topicId, members: [] };
            this.consumerGroups.set(groupId, group);
        }

        group.members.push({
            id: consumerId,
            assignedPartitions: [],
            currentOffset: 0,
            lastProcessedTimestamp: Date.now()
        });

        this.rebalance(groupId);
    }

    private rebalance(groupId: string) {
        const group = this.consumerGroups.get(groupId);
        if (!group) return;

        const topic = this.topics.get(group.topicId);
        if (!topic) return;

        // Rebalance partitions among consumers
        const partitionCount = topic.partitions;
        const memberCount = group.members.length;

        group.members.forEach((member, index) => {
            member.assignedPartitions = [];
            for (let i = 0; i < partitionCount; i++) {
                if (i % memberCount === index) {
                    member.assignedPartitions.push(i);
                }
            }
        });
    }
}

export const simulator = new KafkaSimulator();
