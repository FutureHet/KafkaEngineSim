import { BrokerNode as BrokerNodeType, KafkaPartition } from '../types';
import { Server, Wifi, WifiOff, Crown, Power } from 'lucide-react';
import { PartitionChip } from './PartitionChip';
import { motion } from 'framer-motion';

interface BrokerNodeProps {
    broker: BrokerNodeType;
    partitions: { topicId: string; partition: KafkaPartition }[];
    consumerOffsets: Map<number, { offset: number; consumerId: string }>;
    onRemove: () => void;
    flashPartitionId?: number | null; // Which partition just received a message
}

export const BrokerNodeComponent: React.FC<BrokerNodeProps> = ({
    broker,
    partitions,
    consumerOffsets,
    onRemove,
    flashPartitionId
}) => {
    const isOnline = broker.status === 'online';

    return (
        <motion.div
            layout
            initial={{ opacity: 0, scale: 0.95 }}
            animate={{ opacity: 1, scale: 1 }}
            exit={{ opacity: 0, scale: 0.9 }}
            className={`glass-panel p-4 transition-all duration-300 ${isOnline
                    ? 'border-white/5 hover:border-accent-purple/20'
                    : 'border-accent-red/20 opacity-50'
                }`}
        >
            {/* Broker header */}
            <div className="flex items-center justify-between mb-3">
                <div className="flex items-center gap-3">
                    <div className={`p-2 rounded-lg ${isOnline ? 'bg-accent-purple/10' : 'bg-accent-red/10'}`}>
                        <Server className={`w-4 h-4 ${isOnline ? 'text-accent-purple' : 'text-accent-red'}`} />
                    </div>
                    <div>
                        <div className="flex items-center gap-2">
                            <span className="text-sm font-bold font-mono text-white/90">{broker.id}</span>
                            {broker.isController && (
                                <span className="flex items-center gap-1 text-[8px] font-bold uppercase tracking-widest text-accent-yellow bg-accent-yellow/10 px-1.5 py-0.5 rounded border border-accent-yellow/20">
                                    <Crown className="w-2.5 h-2.5" /> Controller
                                </span>
                            )}
                        </div>
                        <span className="text-[9px] text-dim font-mono">{broker.host}</span>
                    </div>
                </div>

                <div className="flex items-center gap-2">
                    <div className={`flex items-center gap-1.5 px-2 py-1 rounded text-[9px] font-bold uppercase ${isOnline
                            ? 'bg-accent-green/5 text-accent-green border border-accent-green/10'
                            : 'bg-accent-red/5 text-accent-red border border-accent-red/10'
                        }`}>
                        {isOnline ? <Wifi className="w-3 h-3" /> : <WifiOff className="w-3 h-3" />}
                        {isOnline ? 'Online' : 'Offline'}
                    </div>
                    {isOnline && (
                        <button
                            onClick={onRemove}
                            className="p-1.5 rounded-lg bg-accent-red/5 hover:bg-accent-red/15 border border-accent-red/10 hover:border-accent-red/30 transition-all text-accent-red"
                            title="Take broker offline"
                        >
                            <Power className="w-3 h-3" />
                        </button>
                    )}
                </div>
            </div>

            {/* Partitions hosted on this broker */}
            {isOnline && (
                <div className="space-y-2">
                    {partitions.length === 0 ? (
                        <div className="text-[10px] text-dim text-center py-4 border border-dashed border-white/5 rounded-lg">
                            No partitions assigned
                        </div>
                    ) : (
                        partitions.map(({ partition }) => {
                            const consumerInfo = consumerOffsets.get(partition.id);
                            return (
                                <motion.div
                                    key={partition.id}
                                    animate={flashPartitionId === partition.id ? {
                                        boxShadow: ['0 0 0px rgba(0,210,255,0)', '0 0 20px rgba(0,210,255,0.5)', '0 0 0px rgba(0,210,255,0)']
                                    } : {}}
                                    transition={{ duration: 0.6 }}
                                >
                                    <PartitionChip
                                        partition={partition}
                                        consumerOffset={consumerInfo?.offset || 0}
                                        consumerId={consumerInfo?.consumerId}
                                    />
                                </motion.div>
                            );
                        })
                    )}
                </div>
            )}

            {!isOnline && (
                <div className="text-[10px] text-accent-red/60 text-center py-3 font-mono">
                    Partitions reassigned to surviving brokers
                </div>
            )}
        </motion.div>
    );
};
