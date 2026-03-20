import React from 'react';
import { simulator } from '../engine/KafkaSimulator';
import { Cpu, Users, ArrowDownCircle, RefreshCw } from 'lucide-react';

interface ConsumerViewProps {
    groupId: string;
    topicId: string;
    onConsume: () => void;
}

export const ConsumerView: React.FC<ConsumerViewProps> = ({ groupId, topicId, onConsume }) => {
    const group = simulator.consumerGroups.get(groupId);

    const handleAddConsumer = () => {
        const uniqueId = `consumer-${Math.floor(Math.random() * 1000)}`;
        simulator.addConsumer(groupId, uniqueId, topicId);
        onConsume();
    };

    return (
        <div className="glass-panel p-6 consumer-view h-full flex flex-col">
            <div className="flex items-center justify-between mb-6">
                <div className="flex items-center gap-3">
                    <Users className="w-5 h-5 text-accent-green" />
                    <h3 className="text-lg font-semibold tracking-tight">Consumer Group</h3>
                </div>
                <div className="bg-white/5 border border-white/10 px-2 py-0.5 rounded text-[10px] font-bold text-dim uppercase">
                    {groupId}
                </div>
            </div>

            <div className="flex-1 space-y-4 overflow-y-auto pr-2 custom-scrollbar">
                {!group || group.members.length === 0 ? (
                    <div className="h-full flex flex-col items-center justify-center opacity-40 border-2 border-dashed border-white/10 rounded-xl p-8 text-center">
                        <ArrowDownCircle className="w-8 h-8 mb-4 stroke-1" />
                        <p className="text-sm">No active consumers. Partitions are unassigned.</p>
                    </div>
                ) : (
                    group.members.map((member) => (
                        <div key={member.id} className="bg-black/40 border border-white/10 rounded-lg p-4 transition-all hover:border-accent-green/30">
                            <div className="flex justify-between items-center mb-4">
                                <div className="flex items-center gap-2">
                                    <Cpu className="w-4 h-4 text-accent-green" />
                                    <span className="text-sm font-bold">{member.id}</span>
                                </div>
                                <div className="flex items-center gap-1.5 px-2 py-0.5 rounded bg-accent-green/10 text-accent-green border border-accent-green/20">
                                    <div className="w-1.5 h-1.5 rounded-full bg-accent-green animate-pulse" />
                                    <span className="text-[10px] font-bold uppercase tracking-tighter">Active</span>
                                </div>
                            </div>

                            <div className="space-y-3">
                                <div className="flex flex-col gap-1.5">
                                    <span className="text-[10px] text-dim uppercase tracking-widest font-bold">Assigned Partitions</span>
                                    <div className="flex gap-2">
                                        {member.assignedPartitions.map(pId => (
                                            <span
                                                key={pId}
                                                className="bg-accent-blue/10 border border-accent-blue/20 text-accent-blue text-[10px] font-bold px-2 py-0.5 rounded"
                                            >
                                                P{pId}
                                            </span>
                                        ))}
                                    </div>
                                </div>

                                <div className="flex justify-between items-end">
                                    <div className="flex flex-col gap-0.5">
                                        <span className="text-[10px] text-dim uppercase tracking-widest font-bold">Current Offset</span>
                                        <span className="text-xl font-mono leading-none">{member.currentOffset}</span>
                                    </div>
                                    <button
                                        className="p-1.5 bg-white/5 hover:bg-white/10 rounded-md transition-all border border-white/10"
                                        title="Manually Poll"
                                        onClick={onConsume}
                                    >
                                        <RefreshCw className="w-3.5 h-3.5 text-dim" />
                                    </button>
                                </div>
                            </div>
                        </div>
                    ))
                )}
            </div>

            <div className="mt-6 pt-6 border-t border-white/5">
                <button
                    onClick={handleAddConsumer}
                    className="w-full bg-white/5 border border-white/10 hover:bg-white/10 text-white p-3 rounded-lg font-bold transition-all text-sm flex items-center justify-center gap-2"
                >
                    <Users className="w-4 h-4" />
                    Scale Consumer Group
                </button>
            </div>
        </div>
    );
};
