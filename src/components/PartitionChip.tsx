import { KafkaPartition } from '../types';
import { HardDrive } from 'lucide-react';
import { motion } from 'framer-motion';

interface PartitionChipProps {
    partition: KafkaPartition;
    consumerOffset: number;
    consumerId?: string;
}

export const PartitionChip: React.FC<PartitionChipProps> = ({ partition, consumerOffset, consumerId }) => {
    const lag = Math.max(0, partition.logEndOffset - consumerOffset);
    const progress = partition.logEndOffset > 0
        ? Math.min((consumerOffset / partition.logEndOffset) * 100, 100)
        : 0;

    return (
        <div className="bg-black/40 border border-white/5 rounded-lg p-3 hover:border-accent-blue/20 transition-all group">
            {/* Partition header */}
            <div className="flex items-center justify-between mb-2">
                <div className="flex items-center gap-2">
                    <HardDrive className="w-3 h-3 text-accent-blue" />
                    <span className="text-[11px] font-bold font-mono text-white/80">P-{partition.id}</span>
                    <span className="text-[10px] text-accent-yellow" title="Leader">★</span>
                </div>
                <div className="flex items-center gap-3 text-[9px] font-mono text-dim">
                    <span>LEO: <span className="text-white/60">{partition.logEndOffset}</span></span>
                    <span className={`font-bold ${lag > 5 ? 'text-accent-red' : lag > 0 ? 'text-accent-yellow' : 'text-accent-green'}`}>
                        Lag: {lag}
                    </span>
                </div>
            </div>

            {/* Progress bar */}
            <div className="h-5 bg-black/60 rounded border border-white/5 overflow-hidden relative">
                <motion.div
                    initial={{ width: 0 }}
                    animate={{ width: `${progress}%` }}
                    transition={{ duration: 0.3, ease: 'easeOut' }}
                    className="absolute left-0 top-0 h-full bg-gradient-to-r from-accent-green/40 to-accent-green/20"
                />
                {/* Segment markers */}
                <div className="absolute inset-0 flex items-center px-1 gap-[2px]">
                    {Array.from({ length: 20 }).map((_, i) => {
                        const isWritten = i < Math.min(partition.logEndOffset, 20);
                        const isConsumed = i < Math.min(consumerOffset, 20);
                        return (
                            <div
                                key={i}
                                className={`flex-1 h-3 rounded-sm transition-all duration-150 ${isConsumed
                                    ? 'bg-accent-green/60'
                                    : isWritten
                                        ? 'bg-accent-blue/30'
                                        : 'bg-white/5'
                                    }`}
                            />
                        );
                    })}
                </div>
                {partition.logEndOffset === 0 && (
                    <div className="absolute inset-0 flex items-center justify-center">
                        <span className="text-[8px] text-dim font-mono uppercase tracking-widest">Empty</span>
                    </div>
                )}
            </div>

            {/* Consumer assignment */}
            {consumerId && (
                <div className="mt-1.5 text-[8px] text-dim font-mono flex items-center gap-1">
                    <span className="text-accent-green">→</span> {consumerId} @ offset {consumerOffset}
                </div>
            )}
        </div>
    );
};
