import { simulator } from '../engine/KafkaSimulator';
import { Cpu, Users, ArrowDownCircle, RefreshCw, BarChart, Activity, Trash2 } from 'lucide-react';
import { motion, AnimatePresence } from 'framer-motion';

interface ConsumerViewProps {
    groupId: string;
    topicId: string;
    onConsume: () => void;
}

let consumerCounter = 1;

export const ConsumerView: React.FC<ConsumerViewProps> = ({ groupId, topicId, onConsume }) => {
    const group = simulator.consumerGroups.get(groupId);

    const handleAddConsumer = () => {
        const uniqueId = `consumer-${consumerCounter++}`;
        simulator.addConsumer(groupId, uniqueId, topicId);
        onConsume();
    };

    const handleRemoveConsumer = (consumerId: string) => {
        simulator.removeConsumer(groupId, consumerId);
        onConsume();
    };

    return (
        <div className="flex flex-col h-full">
            <div className="flex-1 space-y-3 overflow-y-auto p-4 custom-scrollbar">
                <AnimatePresence mode="popLayout">
                    {!group || group.members.length === 0 ? (
                        <motion.div
                            initial={{ opacity: 0 }}
                            animate={{ opacity: 1 }}
                            className="h-full flex flex-col items-center justify-center opacity-40 border-2 border-dashed border-white/5 rounded-xl p-6 text-center"
                        >
                            <ArrowDownCircle className="w-8 h-8 mb-3 stroke-1" />
                            <p className="text-xs font-bold uppercase tracking-wider">No consumers</p>
                            <p className="text-[10px] text-dim">Add consumers to start polling</p>
                        </motion.div>
                    ) : (
                        group.members.map((member, index) => (
                            <motion.div
                                key={member.id}
                                layout
                                initial={{ x: 20, opacity: 0 }}
                                animate={{ x: 0, opacity: 1 }}
                                exit={{ x: -20, opacity: 0 }}
                                transition={{ delay: index * 0.06 }}
                                className="bg-black/30 border border-white/5 rounded-xl p-3 hover:border-accent-green/20 transition-all group"
                            >
                                {/* Header */}
                                <div className="flex justify-between items-center mb-2.5">
                                    <div className="flex items-center gap-2">
                                        <div className="p-1.5 bg-accent-green/10 rounded-lg">
                                            <Cpu className="w-3 h-3 text-accent-green" />
                                        </div>
                                        <div>
                                            <span className="text-[11px] font-bold font-mono text-white/90">{member.id}</span>
                                        </div>
                                    </div>
                                    <div className="flex items-center gap-1.5">
                                        <div className="flex items-center gap-1 px-1.5 py-0.5 rounded bg-accent-green/5 border border-accent-green/10">
                                            <div className="w-1 h-1 rounded-full bg-accent-green animate-pulse" />
                                            <span className="text-[8px] font-bold text-accent-green uppercase">Live</span>
                                        </div>
                                        <button
                                            onClick={() => handleRemoveConsumer(member.id)}
                                            className="p-1 rounded bg-accent-red/5 hover:bg-accent-red/15 border border-accent-red/10 transition-all text-accent-red opacity-0 group-hover:opacity-100"
                                            title="Remove consumer"
                                        >
                                            <Trash2 className="w-2.5 h-2.5" />
                                        </button>
                                    </div>
                                </div>

                                {/* Partitions */}
                                <div className="mb-2">
                                    <div className="flex items-center justify-between text-[8px] text-dim uppercase tracking-widest font-bold mb-1">
                                        <span>Assigned</span>
                                        <span className="text-accent-blue">{member.assignedPartitions.length}p</span>
                                    </div>
                                    <div className="flex flex-wrap gap-1">
                                        {member.assignedPartitions.map(pId => (
                                            <span
                                                key={pId}
                                                className="bg-accent-blue/10 border border-accent-blue/15 text-accent-blue text-[9px] font-bold px-2 py-0.5 rounded"
                                            >
                                                P{pId}
                                            </span>
                                        ))}
                                    </div>
                                </div>

                                {/* Offset */}
                                <div className="flex justify-between items-end bg-white/[0.02] rounded-lg p-2.5 border border-white/5">
                                    <div>
                                        <span className="text-[8px] text-dim uppercase tracking-widest font-bold flex items-center gap-1 mb-0.5">
                                            <BarChart className="w-2.5 h-2.5" /> Offset
                                        </span>
                                        <span className="text-xl font-mono leading-none font-bold text-accent-green neon-text-green">
                                            {member.currentOffset}
                                        </span>
                                    </div>
                                    <motion.button
                                        whileHover={{ scale: 1.1, rotate: 180 }}
                                        whileTap={{ scale: 0.9 }}
                                        className="p-1.5 bg-accent-green/10 hover:bg-accent-green/20 rounded-lg border border-accent-green/15 transition-all"
                                        title="Force poll"
                                        onClick={onConsume}
                                    >
                                        <RefreshCw className="w-3 h-3 text-accent-green" />
                                    </motion.button>
                                </div>
                            </motion.div>
                        ))
                    )}
                </AnimatePresence>
            </div>

            {/* Scale button */}
            <div className="p-4 border-t border-white/5">
                <motion.button
                    whileHover={{ scale: 1.02 }}
                    whileTap={{ scale: 0.98 }}
                    onClick={handleAddConsumer}
                    className="w-full bg-accent-green/10 border border-accent-green/30 hover:bg-accent-green/20 text-accent-green hover:text-white p-3 rounded-xl font-bold uppercase tracking-widest transition-all text-[10px] flex items-center justify-center gap-2 hover:shadow-[0_0_15px_rgba(0,255,170,0.15)]"
                >
                    <Activity className="w-3.5 h-3.5" />
                    Add Consumer
                </motion.button>
            </div>
        </div>
    );
};
