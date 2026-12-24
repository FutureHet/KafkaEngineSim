import { useState } from 'react';
import { simulator } from '../engine/KafkaSimulator';
import { CleanupPolicy } from '../types';
import { AlertTriangle, Database, Plus, X } from 'lucide-react';
import { motion } from 'framer-motion';

interface TopicManagerModalProps {
  onClose: () => void;
  onSelectTopic: (topicId: string) => void;
  onUpdate: () => void;
}

export const TopicManagerModal: React.FC<TopicManagerModalProps> = ({
  onClose,
  onSelectTopic,
  onUpdate,
}) => {
  const [name, setName] = useState('payments-events');
  const [partitions, setPartitions] = useState(3);
  const [rf, setRf] = useState(Math.min(2, simulator.getReachableBrokers().length));
  const [minIsr, setMinIsr] = useState(1);
  const [policy, setPolicy] = useState<CleanupPolicy>('delete');
  const [segSize, setSegSize] = useState(8);
  const [error, setError] = useState<string | null>(null);

  const topics = Array.from(simulator.topics.values());
  const maxRf = Math.max(1, simulator.getReachableBrokers().length);

  const handleCreate = () => {
    const created = simulator.createTopic(name, partitions, rf, {
      minInSyncReplicas: Math.min(minIsr, rf),
      cleanupPolicy: policy,
      segmentSizeMessages: segSize,
    });
    if (!created) {
      setError('Topic already exists or invalid name.');
      return;
    }
    simulator.createConsumerGroup(`${created.id}-group`, created.id, 'cooperative-sticky', 'earliest');
    simulator.addConsumer(`${created.id}-group`);
    setError(null);
    onSelectTopic(created.id);
    onUpdate();
    onClose();
  };

  return (
    <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/70 backdrop-blur-sm p-4" onClick={onClose}>
      <motion.div
        initial={{ opacity: 0, scale: 0.96, y: 10 }}
        animate={{ opacity: 1, scale: 1, y: 0 }}
        onClick={(e) => e.stopPropagation()}
        className="w-full max-w-2xl max-h-[85vh] flex flex-col glass-panel border-white/15 overflow-hidden"
      >
        <div className="px-5 py-3.5 border-b border-white/10 flex items-center justify-between bg-white/[0.02]">
          <div className="flex items-center gap-2.5">
            <Database className="w-4 h-4 text-accent-purple" />
            <h2 className="text-sm font-bold text-white">Topic Manager</h2>
          </div>
          <button onClick={onClose} className="p-1.5 rounded-lg hover:bg-white/10 text-dim hover:text-white">
            <X className="w-4 h-4" />
          </button>
        </div>

        <div className="flex-1 overflow-y-auto p-5 space-y-5 custom-scrollbar">
          {/* Existing topics */}
          <div>
            <h3 className="text-[10px] font-bold uppercase tracking-widest text-dim mb-2">Existing Topics</h3>
            <div className="space-y-2">
              {topics.map(t => (
                <div
                  key={t.id}
                  className="bg-black/40 border border-white/10 rounded-xl p-3 flex flex-wrap items-center justify-between gap-3"
                >
                  <div>
                    <button
                      onClick={() => {
                        onSelectTopic(t.id);
                        onClose();
                      }}
                      className="text-xs font-mono font-bold text-accent-blue hover:underline"
                    >
                      {t.name}
                    </button>
                    <div className="text-[9px] font-mono text-dim mt-0.5">
                      {t.partitions}P • RF={t.replicationFactor} • min.isr={t.minInSyncReplicas} • policy={t.cleanupPolicy} • seg={t.segmentSizeMessages}
                    </div>
                  </div>
                  <div className="flex items-center gap-2">
                    <button
                      disabled={t.partitions >= 12}
                      onClick={() => {
                        simulator.expandTopicPartitions(t.id, t.partitions + 1);
                        onUpdate();
                      }}
                      className="px-2.5 py-1 rounded-lg bg-accent-purple/15 hover:bg-accent-purple/25 border border-accent-purple/30 text-accent-purple text-[9px] font-bold uppercase disabled:opacity-30"
                      title="Expand partitions live (changes hash(key) % N)"
                    >
                      +1 Partition
                    </button>
                  </div>
                </div>
              ))}
            </div>
            <div className="mt-2 flex items-start gap-2 text-[10px] text-accent-yellow/90 bg-accent-yellow/5 border border-accent-yellow/20 rounded-lg px-3 py-2">
              <AlertTriangle className="w-3.5 h-3.5 shrink-0 mt-0.5" />
              <span>Expanding a topic&apos;s partition count triggers a consumer group rebalance and changes `murmur2(key) % N` for future writes!</span>
            </div>
          </div>

          {/* Create new topic */}
          <div className="pt-4 border-t border-white/10 space-y-3">
            <h3 className="text-[10px] font-bold uppercase tracking-widest text-accent-green flex items-center gap-1.5">
              <Plus className="w-3 h-3" /> Create New Topic
            </h3>

            <div className="grid grid-cols-1 sm:grid-cols-2 gap-3 text-xs">
              <div>
                <label className="text-[9px] text-dim uppercase font-bold block mb-1">Topic Name</label>
                <input
                  value={name}
                  onChange={(e) => setName(e.target.value)}
                  className="w-full bg-black/50 border border-white/10 rounded-lg px-3 py-2 font-mono text-xs focus:outline-none focus:border-accent-purple/50"
                />
              </div>
              <div>
                <label className="text-[9px] text-dim uppercase font-bold block mb-1">Cleanup Policy</label>
                <select
                  value={policy}
                  onChange={(e) => setPolicy(e.target.value as CleanupPolicy)}
                  className="w-full bg-black/50 border border-white/10 rounded-lg px-3 py-2 font-mono text-xs focus:outline-none"
                >
                  <option value="delete" className="bg-[#0d1117]">delete (time/size retention)</option>
                  <option value="compact" className="bg-[#0d1117]">compact (latest value per key)</option>
                </select>
              </div>
              <div>
                <label className="text-[9px] text-dim uppercase font-bold block mb-1">Partitions ({partitions})</label>
                <input type="range" min={1} max={12} value={partitions} onChange={(e) => setPartitions(Number(e.target.value))} className="w-full accent-accent-blue" />
              </div>
              <div>
                <label className="text-[9px] text-dim uppercase font-bold block mb-1">Replication Factor ({rf} / max {maxRf})</label>
                <input type="range" min={1} max={maxRf} value={Math.min(rf, maxRf)} onChange={(e) => setRf(Number(e.target.value))} className="w-full accent-accent-purple" />
              </div>
              <div>
                <label className="text-[9px] text-dim uppercase font-bold block mb-1">min.insync.replicas ({Math.min(minIsr, rf)})</label>
                <input type="range" min={1} max={rf} value={Math.min(minIsr, rf)} onChange={(e) => setMinIsr(Number(e.target.value))} className="w-full accent-accent-green" />
              </div>
              <div>
                <label className="text-[9px] text-dim uppercase font-bold block mb-1">Segment Roll Size ({segSize} msgs)</label>
                <input type="range" min={4} max={20} value={segSize} onChange={(e) => setSegSize(Number(e.target.value))} className="w-full accent-accent-yellow" />
              </div>
            </div>

            {error && <div className="text-[11px] font-mono text-accent-red">{error}</div>}

            <button
              onClick={handleCreate}
              className="w-full py-2.5 rounded-xl vibrant-gradient-blue text-white font-bold text-xs uppercase tracking-wider hover:shadow-[0_0_20px_rgba(0,210,255,0.25)] transition-all"
            >
              Create Topic & Default Consumer Group
            </button>
          </div>
        </div>
      </motion.div>
    </div>
  );
};
