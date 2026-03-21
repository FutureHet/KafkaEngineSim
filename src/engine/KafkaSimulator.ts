import {
    KafkaMessage,
    KafkaPartition,
    KafkaTopic,
    BrokerNode,
    ConsumerGroup,
    MessageFlowEvent
} from '../types';

type FlowCallback = (event: MessageFlowEvent) => void;

export class KafkaSimulator {
    topics: Map<string, KafkaTopic> = new Map();
    partitions: Map<string, KafkaPartition[]> = new Map();
    brokers: BrokerNode[] = [];
    consumerGroups: Map<string, ConsumerGroup> = new Map();

    private flowListeners: FlowCallback[] = [];
    private nextBrokerId = 0;

    constructor(brokerCount: number = 3) {
        this.initializeBrokers(brokerCount);
    }

    // --- Flow event system ---
    onFlow(cb: FlowCallback) {
        this.flowListeners.push(cb);
        return () => {
            this.flowListeners = this.flowListeners.filter(l => l !== cb);
        };
    }

    private emitFlow(event: MessageFlowEvent) {
        this.flowListeners.forEach(cb => cb(event));
    }

    // --- Broker management ---
    private initializeBrokers(count: number) {
        for (let i = 0; i < count; i++) {
            this.brokers.push({
                id: `broker-${this.nextBrokerId}`,
                host: `localhost:909${this.nextBrokerId}`,
                status: 'online',
                isController: i === 0
            });
            this.nextBrokerId++;
        }
    }

    getOnlineBrokers(): BrokerNode[] {
        return this.brokers.filter(b => b.status === 'online');
    }

    addBroker(): BrokerNode {
        const broker: BrokerNode = {
            id: `broker-${this.nextBrokerId}`,
            host: `localhost:909${this.nextBrokerId}`,
            status: 'online',
            isController: false
        };
        this.nextBrokerId++;
        this.brokers.push(broker);

        // Rebalance partition leadership across all online brokers
        this.rebalancePartitions();
        return broker;
    }

    removeBroker(brokerId: string) {
        const broker = this.brokers.find(b => b.id === brokerId);
        if (!broker) return;

        // Don't allow removing the last broker
        const onlineCount = this.getOnlineBrokers().length;
        if (onlineCount <= 1) return;

        broker.status = 'offline';

        // If this was the controller, elect a new one
        if (broker.isController) {
            broker.isController = false;
            const newController = this.getOnlineBrokers()[0];
            if (newController) newController.isController = true;
        }

        // Reassign leadership of partitions that had this broker as leader
        this.rebalancePartitions();
    }

    private rebalancePartitions() {
        const onlineBrokers = this.getOnlineBrokers();
        if (onlineBrokers.length === 0) return;

        this.partitions.forEach((partList) => {
            partList.forEach((partition, idx) => {
                // Assign leader round-robin across online brokers
                const leaderBroker = onlineBrokers[idx % onlineBrokers.length];
                partition.leadBrokerId = leaderBroker.id;

                // Replicas = all online brokers (simplified)
                partition.replicaBrokerIds = onlineBrokers.map(b => b.id);
            });
        });
    }

    // --- Topic management ---
    createTopic(name: string, partitionCount: number = 3, replicationFactor: number = 1) {
        const topic: KafkaTopic = {
            id: name,
            name,
            partitions: partitionCount,
            replicationFactor
        };
        this.topics.set(topic.id, topic);

        const onlineBrokers = this.getOnlineBrokers();
        const topicPartitions: KafkaPartition[] = [];
        for (let i = 0; i < partitionCount; i++) {
            const leaderBroker = onlineBrokers[i % onlineBrokers.length];
            topicPartitions.push({
                id: i,
                topicId: topic.id,
                leadBrokerId: leaderBroker.id,
                replicaBrokerIds: onlineBrokers.map(b => b.id),
                messages: [],
                logEndOffset: 0,
                highWatermark: 0,
            });
        }
        this.partitions.set(topic.id, topicPartitions);
        return topic;
    }

    // --- Produce ---
    produce(topicId: string, key: string | null, value: string): KafkaMessage | null {
        const topicPartitions = this.partitions.get(topicId);
        if (!topicPartitions) return null;

        // Partitioning strategy
        let partitionId = 0;
        if (key) {
            let hash = 0;
            for (let i = 0; i < key.length; i++) {
                hash = ((hash << 5) - hash) + key.charCodeAt(i);
                hash |= 0;
            }
            partitionId = Math.abs(hash) % topicPartitions.length;
        } else {
            partitionId = Math.floor(Math.random() * topicPartitions.length);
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
        partition.highWatermark = partition.messages.length;

        // Emit flow event for animation
        this.emitFlow({
            id: message.id,
            type: 'produce',
            brokerId: partition.leadBrokerId,
            partitionId: partition.id,
            timestamp: Date.now()
        });

        return message;
    }

    // --- Consumer management ---
    getLag(topicId: string, groupId: string): number {
        const group = this.consumerGroups.get(groupId);
        const topicPartitions = this.partitions.get(topicId);
        if (!group || !topicPartitions) return 0;

        let totalLag = 0;
        group.members.forEach(member => {
            member.assignedPartitions.forEach(pId => {
                const partition = topicPartitions[pId];
                if (partition) {
                    totalLag += Math.max(0, partition.logEndOffset - member.currentOffset);
                }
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

        this.rebalanceConsumers(groupId);
    }

    removeConsumer(groupId: string, consumerId: string) {
        const group = this.consumerGroups.get(groupId);
        if (!group) return;

        group.members = group.members.filter(m => m.id !== consumerId);
        this.rebalanceConsumers(groupId);
    }

    private rebalanceConsumers(groupId: string) {
        const group = this.consumerGroups.get(groupId);
        if (!group) return;

        const topic = this.topics.get(group.topicId);
        if (!topic) return;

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

    // Get partitions hosted by a specific broker (as leader)
    getPartitionsForBroker(brokerId: string): { topicId: string; partition: KafkaPartition }[] {
        const result: { topicId: string; partition: KafkaPartition }[] = [];
        this.partitions.forEach((partList, topicId) => {
            partList.forEach(p => {
                if (p.leadBrokerId === brokerId) {
                    result.push({ topicId, partition: p });
                }
            });
        });
        return result;
    }
}

export const simulator = new KafkaSimulator();
