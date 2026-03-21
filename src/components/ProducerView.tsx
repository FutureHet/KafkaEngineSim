import { useState } from 'react';
import { simulator } from '../engine/KafkaSimulator';
import { Layers, Play, Zap, Terminal } from 'lucide-react';

interface ProducerViewProps {
    topicId: string;
    onMessageProduced: () => void;
}

export const ProducerView: React.FC<ProducerViewProps> = ({ topicId, onMessageProduced }) => {
    const [payload, setPayload] = useState('{"order_id": 123, "status": "pending"}');
    const [key, setKey] = useState('');
    const [batchSize, setBatchSize] = useState(1);
    const [isPublishing, setIsPublishing] = useState(false);

    const handleProduce = () => {
        setIsPublishing(true);
        for (let i = 0; i < batchSize; i++) {
            simulator.produce(topicId, key || null, payload);
            onMessageProduced();
        }
        setTimeout(() => setIsPublishing(false), 300);
    };

    return (
        <div className="flex flex-col gap-5 h-full">
            {/* Routing Key */}
            <div>
                <div className="flex items-center gap-2 mb-2">
                    <Zap className="w-3.5 h-3.5 text-accent-blue" />
                    <span className="text-[10px] text-dim uppercase tracking-widest font-bold">Routing Key</span>
                </div>
                <input
                    type="text"
                    className="w-full bg-black/40 border border-white/10 rounded-lg px-4 py-2.5 text-sm focus:outline-none focus:border-accent-blue/50 focus:ring-1 focus:ring-accent-blue/20 transition-all font-mono placeholder:text-white/20"
                    placeholder="e.g. user_id_123"
                    value={key}
                    onChange={(e) => setKey(e.target.value)}
                />
            </div>

            {/* Payload */}
            <div>
                <div className="flex items-center gap-2 mb-2">
                    <Terminal className="w-3.5 h-3.5 text-accent-blue" />
                    <span className="text-[10px] text-dim uppercase tracking-widest font-bold">Event Payload</span>
                </div>
                <textarea
                    className="w-full h-28 bg-black/40 border border-white/10 rounded-lg px-4 py-3 text-xs font-mono focus:outline-none focus:border-accent-blue/50 transition-all custom-scrollbar resize-none placeholder:text-white/20"
                    value={payload}
                    onChange={(e) => setPayload(e.target.value)}
                />
            </div>

            {/* Actions pinned to bottom */}
            <div className="mt-auto space-y-3 pt-4 border-t border-white/5">
                {/* Batch Selector */}
                <div className="flex gap-2">
                    {[1, 10, 100].map(size => (
                        <button
                            key={size}
                            onClick={() => setBatchSize(size)}
                            className={`flex-1 py-2 rounded-lg text-[10px] font-bold tracking-widest uppercase transition-all border ${batchSize === size
                                    ? 'bg-accent-blue/15 border-accent-blue/40 text-accent-blue'
                                    : 'bg-white/[0.02] border-white/5 text-dim hover:text-white/60 hover:bg-white/5'
                                }`}
                        >
                            x{size}
                        </button>
                    ))}
                </div>

                {/* Emit Button */}
                <button
                    onClick={handleProduce}
                    disabled={isPublishing}
                    className={`w-full h-12 rounded-xl flex items-center justify-center gap-3 transition-all duration-200 active:scale-[0.98] text-white font-bold text-sm uppercase tracking-wide ${isPublishing
                            ? 'vibrant-gradient-blue opacity-70 scale-[0.99]'
                            : 'vibrant-gradient-blue hover:shadow-[0_0_20px_rgba(0,210,255,0.3)]'
                        }`}
                >
                    <Play className={`w-4 h-4 fill-current ${isPublishing ? 'animate-ping' : ''}`} />
                    Publish Event
                </button>
            </div>

            {/* Status chips */}
            <div className="grid grid-cols-2 gap-2">
                <div className="bg-white/[0.02] border border-white/5 rounded-lg px-3 py-2">
                    <div className="text-[8px] text-dim uppercase tracking-widest mb-0.5">Strategy</div>
                    <div className="text-[10px] font-mono text-accent-green">HASH</div>
                </div>
                <div className="bg-white/[0.02] border border-white/5 rounded-lg px-3 py-2">
                    <div className="text-[8px] text-dim uppercase tracking-widest mb-0.5">Batch</div>
                    <div className="text-[10px] font-mono text-accent-blue">x{batchSize}</div>
                </div>
            </div>
        </div>
    );
};
