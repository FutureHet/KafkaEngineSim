import React, { useState } from 'react';
import { simulator } from '../engine/KafkaSimulator';
import { Send, Hash, Layers } from 'lucide-react';

interface ProducerViewProps {
    onMessageProduced: () => void;
    topicId: string;
}

export const ProducerView: React.FC<ProducerViewProps> = ({ onMessageProduced, topicId }) => {
    const [payload, setPayload] = useState('{"order_id": 123, "status": "pending"}');
    const [key, setKey] = useState('');
    const [throughput, setThroughput] = useState(0);

    const handleProduce = () => {
        simulator.produce(topicId, key || null, payload);
        onMessageProduced();
    };

    const handleBatchProduce = (num: number) => {
        for (let i = 0; i < num; i++) {
            simulator.produce(topicId, key || null, JSON.stringify({ ...JSON.parse(payload), id: Math.random() }));
        }
        onMessageProduced();
    };

    return (
        <div className="glass-panel p-6 producer-view">
            <div className="flex items-center gap-3 mb-6">
                <Send className="w-5 h-5 text-accent-blue" />
                <h3 className="text-lg font-semibold">Producer Node</h3>
            </div>

            <div className="space-y-4">
                <div>
                    <label className="text-xs text-dim mb-1 block uppercase font-bold tracking-wider">Topic</label>
                    <div className="bg-black/40 p-2 rounded border border-border text-sm font-mono text-accent-green">
                        {topicId}
                    </div>
                </div>

                <div>
                    <label className="text-xs text-dim mb-1 block uppercase font-bold tracking-wider">Partition Key (Optional)</label>
                    <div className="relative">
                        <Hash className="absolute left-3 top-1/2 -translate-y-1/2 w-4 h-4 text-dim/50" />
                        <input
                            value={key}
                            onChange={(e) => setKey(e.target.value)}
                            placeholder="e.g. user_id_123"
                            className="w-full bg-black/40 border border-border rounded p-2 pl-10 text-sm focus:border-accent-blue outline-none"
                        />
                    </div>
                </div>

                <div>
                    <label className="text-xs text-dim mb-1 block uppercase font-bold tracking-wider">Payload (JSON)</label>
                    <textarea
                        value={payload}
                        onChange={(e) => setPayload(e.target.value)}
                        className="w-full bg-black/40 border border-border rounded p-2 text-sm font-mono h-24 focus:border-accent-blue outline-none"
                    />
                </div>

                <div className="grid grid-cols-1 gap-2">
                    <button
                        onClick={handleProduce}
                        className="bg-accent-blue hover:bg-blue-600 text-white p-2 rounded font-bold transition-all text-sm flex items-center justify-center gap-2"
                    >
                        <Layers className="w-4 h-4" />
                        Publish Event [offset: {simulator.partitions.get(topicId)?.[0]?.logEndOffset || 0}]
                    </button>

                    <div className="grid grid-cols-2 gap-2">
                        <button
                            onClick={() => handleBatchProduce(10)}
                            className="bg-white/5 hover:bg-white/10 text-white p-2 rounded text-xs border border-white/10 transition-all font-medium"
                        >
                            Batch x10
                        </button>
                        <button
                            onClick={() => handleBatchProduce(100)}
                            className="bg-white/5 hover:bg-white/10 text-white p-2 rounded text-xs border border-white/10 transition-all font-medium"
                        >
                            Batch x100
                        </button>
                    </div>
                </div>
            </div>
        </div>
    );
};
