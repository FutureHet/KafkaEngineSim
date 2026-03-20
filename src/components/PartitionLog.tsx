import React from 'react';
import { KafkaPartition } from '../types';
import { Layers, Activity } from 'lucide-react';
import { motion, AnimatePresence } from 'framer-motion';

interface PartitionLogProps {
    partition: KafkaPartition;
    consumerOffset: number;
}

export const PartitionLog: React.FC<PartitionLogProps> = ({ partition, consumerOffset }) => {
    const lag = partition.logEndOffset - consumerOffset;
    const progress = partition.logEndOffset > 0
        ? (consumerOffset / partition.logEndOffset) * 100
        : 100;

    return (
        <div className="bg-white/5 border border-white/10 rounded-xl p-5 hover:border-blue-500/30 transition-all duration-300 group shadow-lg">
            <div className="flex items-center justify-between mb-4">
                <div className="flex items-center gap-3">
                    <div className="bg-blue-500/20 p-1.5 rounded-lg border border-blue-500/30 group-hover:bg-blue-500/30 transition-colors">
                        <Layers className="w-4 h-4 text-accent-blue" />
                    </div>
                    <div>
                        <h3 className="text-sm font-bold tracking-tight text-white/90">Partition-{partition.id}</h3>
                        <span className="text-[10px] text-dim font-bold uppercase tracking-wider">Broker-{partition.brokerId.split('-')[1] || '0'} [Leader]</span>
                    </div>
                </div>

                <div className="text-right">
                    <div className="text-[10px] text-dim font-bold uppercase tracking-widest mb-0.5">Partition Lag</div>
                    <div className={`text-xs font-mono font-bold ${lag > 5 ? 'text-red-500 animate-pulse' : 'text-accent-green'}`}>
                        {lag} pts
                    </div>
                </div>
            </div>

            <div className="relative">
                {/* The Log Visualizer */}
                <div className="h-10 bg-black/40 rounded-lg border border-white/5 overflow-hidden flex items-center px-4 gap-1.5 relative group/bar">
                    {/* Neon Progress Bar for offset */}
                    <motion.div
                        initial={{ width: 0 }}
                        animate={{ width: `${progress}%` }}
                        className="absolute left-0 h-full bg-gradient-to-r from-blue-600/20 to-blue-400/40 border-r-2 border-accent-blue/60 z-10"
                    />

                    {/* Message Segments */}
                    {Array.from({ length: Math.min(partition.logEndOffset, 24) }).map((_, i) => {
                        const isRead = i < (consumerOffset % 24);
                        return (
                            <motion.div
                                key={i}
                                initial={{ opacity: 0, scale: 0.8 }}
                                animate={{ opacity: 1, scale: 1 }}
                                className={`w-2 h-5 rounded-sm transition-all duration-300 z-20 ${isRead
                                        ? 'bg-accent-green/60 shadow-[0_0_8px_rgba(0,255,170,0.4)]'
                                        : 'bg-white/10 border border-white/5'
                                    }`}
                            />
                        );
                    })}

                    {partition.logEndOffset === 0 && (
                        <span className="text-[10px] text-dim italic z-20 opacity-50">Empty Segment: Waiting for Inbound Stream...</span>
                    )}
                </div>

                {/* Offset Markers */}
                <div className="flex justify-between mt-2 px-1 text-[9px] font-mono text-dim font-bold uppercase">
                    <span>Start: 0</span>
                    <span className="text-accent-blue bg-blue-500/10 px-1 rounded">Offset: {consumerOffset}</span>
                    <span>LEO: {partition.logEndOffset}</span>
                </div>
            </div>
        </div>
    );
};
