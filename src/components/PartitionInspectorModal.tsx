import { useState } from 'react';
import { simulator } from '../engine/KafkaSimulator';
import { Database, HardDrive, Layers, Shield, Sparkles, X } from 'lucide-react';
import { motion } from 'framer-motion';

interface PartitionInspectorModalProps {
  topicId: string;
  partitionId: number;
  onClose: () => void;
  onUpdate: () => void;
}

export const PartitionInspectorModal: React.FC<PartitionInspectorModalProps> = ({
  topicId,
  partitionId,
  onClose,
  onUpdate,
}) => {
  const [tab, setTab] = useState<'log' | 'replicas' | 'segments'>('log');
  const [compactFeedback, setCompactFeedback] = useState<string | null>(null);

  const topic = simulator.topics.get(topicId);
  const partition = simulator.partitions.get(topicId)?.[partitionId];
  if (!topic || !partition) return null;

  const groups = simulator.getGroupsForTopic(topicId);
  const recentMessages = partition.messages.slice(-120).reverse();

  const handleCompact = () => {
    const removed = simulator.compactPartition(topicId, partitionId);
    setCompactFeedback(
      removed > 0
        ? `Compacted ${removed} older record(s) outside active segment.`
        : 'Nothing to compact yet (roll more segments or send duplicate keys).'
    );
    onUpdate();
    setTimeout(() => setCompactFeedback(null), 3500);
  };

  return (
    <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/70 backdrop-blur-sm p-4" onClick={onClose}>
      <motion.div
        initial={{ opacity: 0, scale: 0.96, y: 12 }}
        animate={{ opacity: 1, scale: 1, y: 0 }}
        exit={{ opacity: 0, scale: 0.96 }}
        onClick={(e) => e.stopPropagation()}
        className="w-full max-w-4xl max-h-[85vh] flex flex-col glass-panel border-white/15 overflow-hidden"
      >
        {/* Header */}
        <div className="px-5 py-3.5 border-b border-white/10 flex items-center justify-between bg-white/[0.02]">
          <div className="flex items-center gap-3">
            <div className="p-2 rounded-lg bg-accent-blue/15">
              <HardDrive className="w-4 h-4 text-accent-blue" />
            </div>
            <div>
              <h2 className="text-sm font-bold font-mono text-white">
                {topic.name} [P-{partition.id}]
              </h2>
              <div className="flex items-center gap-3 text-[10px] font-mono text-dim">
                <span>Leader: <strong className="text-accent-yellow">{partition.leaderBrokerId ?? 'OFFLINE'}</strong></span>
                <span>Epoch: {partition.leaderEpoch}</span>
                <span>Base: {partition.baseOffset}</span>
                <span>HW: <strong className="text-accent-green">{partition.highWatermark}</strong></span>
                <span>LEO: <strong className="text-accent-blue">{partition.logEndOffset}</strong></span>
              </div>
            </div>
          </div>
          <button
            onClick={onClose}
            className="p-1.5 rounded-lg hover:bg-white/10 text-dim hover:text-white transition-all"
          >
            <X className="w-4 h-4" />
          </button>
        </div>

        {/* Sub-tabs */}
        <div className="px-5 py-2 border-b border-white/5 flex items-center justify-between gap-2 bg-black/25">
          <div className="flex gap-1.5">
            {(
              [
                { id: 'log', label: `Append-Only Log (${partition.messages.length})`, icon: Database },
                { id: 'replicas', label: `Replicas & ISR (${partition.isrBrokerIds.length}/${partition.replicaBrokerIds.length})`, icon: Shield },
                { id: 'segments', label: `Disk Segments (${partition.segments.length})`, icon: Layers },
              ] as const
            ).map(item => (
              <button
                key={item.id}
                onClick={() => setTab(item.id)}
                className={`flex items-center gap-1.5 px-3 py-1.5 rounded-lg text-[10px] font-bold uppercase tracking-wider border transition-all ${
                  tab === item.id
                    ? 'bg-accent-blue/15 border-accent-blue/40 text-accent-blue'
                    : 'border-transparent text-dim hover:text-white/80'
                }`}
              >
                <item.icon className="w-3 h-3" /> {item.label}
              </button>
            ))}
          </div>

          <button
            onClick={handleCompact}
            className="flex items-center gap-1.5 px-3 py-1 rounded-lg bg-accent-purple/15 hover:bg-accent-purple/25 border border-accent-purple/30 text-accent-purple text-[10px] font-bold uppercase tracking-wider"
          >
            <Sparkles className="w-3 h-3" /> Run Compaction
          </button>
        </div>

        {compactFeedback && (
          <div className="px-5 py-1.5 bg-accent-purple/10 border-b border-accent-purple/20 text-[10px] font-mono text-accent-purple">
            {compactFeedback}
          </div>
        )}

        {/* Content */}
        <div className="flex-1 overflow-y-auto p-5 custom-scrollbar">
          {tab === 'log' && (
            <div className="space-y-2">
              <div className="flex flex-wrap gap-2 text-[9px] font-mono mb-3">
                <span className="px-2 py-0.5 rounded bg-accent-green/10 text-accent-green border border-accent-green/25">
                  ≤ HW ({partition.highWatermark}): Committed & Visible to Consumers
                </span>
                <span className="px-2 py-0.5 rounded bg-accent-yellow/10 text-accent-yellow border border-accent-yellow/25">
                  &gt; HW: Uncommitted (Waiting for ISR replication)
                </span>
                {groups.map(g => (
                  <span key={g.id} className="px-2 py-0.5 rounded bg-white/5 border border-white/10 flex items-center gap-1.5">
                    <span className="w-2 h-2 rounded-full" style={{ backgroundColor: g.color }} />
                    {g.id}: next offset {g.committedOffsets[partition.id] ?? 0}
                  </span>
                ))}
              </div>

              {recentMessages.length === 0 ? (
                <div className="text-center py-12 text-xs text-dim font-mono border border-dashed border-white/10 rounded-xl">
                  Partition log is empty. Publish events to inspect offsets, keys, and payloads here.
                </div>
              ) : (
                <div className="overflow-x-auto">
                  <table className="w-full text-left font-mono text-[11px] border-collapse">
                    <thead>
                      <tr className="text-[9px] text-dim uppercase border-b border-white/10">
                        <th className="py-2 pr-3">Offset</th>
                        <th className="py-2 pr-3">State</th>
                        <th className="py-2 pr-3">Key</th>
                        <th className="py-2 pr-3">Value Payload</th>
                        <th className="py-2 pr-3">PID / Seq</th>
                        <th className="py-2 pr-3">acks</th>
                        <th className="py-2">Cursors</th>
                      </tr>
                    </thead>
                    <tbody>
                      {recentMessages.map(msg => {
                        const committed = msg.offset < partition.highWatermark;
                        const cursorsHere = groups.filter(
                          g => (g.committedOffsets[partition.id] ?? 0) === msg.offset
                        );
                        return (
                          <tr
                            key={msg.id}
                            className={`border-b border-white/5 transition-colors hover:bg-white/[0.03] ${
                              msg.isTombstone ? 'bg-accent-red/5' : !committed ? 'bg-accent-yellow/[0.04]' : ''
                            }`}
                          >
                            <td className="py-2 pr-3 font-bold text-accent-blue">{msg.offset}</td>
                            <td className="py-2 pr-3">
                              <span
                                className={`text-[9px] px-1.5 py-0.5 rounded border ${
                                  committed
                                    ? 'bg-accent-green/10 text-accent-green border-accent-green/25'
                                    : 'bg-accent-yellow/10 text-accent-yellow border-accent-yellow/25'
                                }`}
                              >
                                {committed ? 'HW OK' : 'WAIT ISR'}
                              </span>
                            </td>
                            <td className="py-2 pr-3 text-accent-purple">{msg.key ?? <span className="text-dim">null</span>}</td>
                            <td className="py-2 pr-3 text-white/85 max-w-[260px] truncate" title={msg.value}>
                              {msg.isTombstone ? (
                                <span className="text-accent-red font-bold">&lt;TOMBSTONE null&gt;</span>
                              ) : (
                                msg.value
                              )}
                            </td>
                            <td className="py-2 pr-3 text-[10px] text-dim">
                              {msg.producerId}:{msg.sequenceNumber}
                            </td>
                            <td className="py-2 pr-3 text-[10px] text-dim">{msg.acks}</td>
                            <td className="py-2">
                              <div className="flex gap-1">
                                {cursorsHere.map(g => (
                                  <span
                                    key={g.id}
                                    className="text-[8px] px-1.5 py-0.5 rounded font-bold text-black"
                                    style={{ backgroundColor: g.color }}
                                    title={`${g.id} will read this offset next`}
                                  >
                                    {g.id}
                                  </span>
                                ))}
                              </div>
                            </td>
                          </tr>
                        );
                      })}
                    </tbody>
                  </table>
                </div>
              )}
            </div>
          )}

          {tab === 'replicas' && (
            <div className="space-y-3">
              <div className="text-xs text-dim leading-relaxed bg-white/[0.02] border border-white/5 rounded-xl p-3">
                Kafka computes <strong className="text-accent-green">High Watermark (HW)</strong> as the minimum Log End Offset across all <strong>In-Sync Replicas (ISR)</strong>. Consumers can only read strictly below HW so they never see uncommitted records that could vanish on leader crash.
              </div>
              <div className="grid grid-cols-1 md:grid-cols-3 gap-3">
                {partition.replicaBrokerIds.map(bId => {
                  const broker = simulator.brokers.find(b => b.id === bId);
                  const isLeader = partition.leaderBrokerId === bId;
                  const inIsr = partition.isrBrokerIds.includes(bId);
                  const leo = partition.replicaLEO[bId] ?? 0;
                  const lag = Math.max(0, partition.logEndOffset - leo);
                  return (
                    <div
                      key={bId}
                      className={`p-3.5 rounded-xl border font-mono text-xs ${
                        isLeader
                          ? 'bg-accent-blue/10 border-accent-blue/35'
                          : inIsr
                            ? 'bg-accent-purple/5 border-white/15'
                            : 'bg-accent-red/5 border-accent-red/30'
                      }`}
                    >
                      <div className="flex items-center justify-between mb-2">
                        <span className="font-bold text-white">{bId}</span>
                        <span className="text-[9px] px-1.5 py-0.5 rounded bg-black/40 border border-white/10">
                          {isLeader ? '★ LEADER' : 'FOLLOWER'}
                        </span>
                      </div>
                      <div className="space-y-1 text-[10px]">
                        <div className="flex justify-between">
                          <span className="text-dim">Broker Status</span>
                          <span className={broker?.status === 'online' ? 'text-accent-green' : 'text-accent-red'}>
                            {broker?.status ?? 'unknown'}
                          </span>
                        </div>
                        <div className="flex justify-between">
                          <span className="text-dim">In-Sync (ISR)</span>
                          <span className={inIsr ? 'text-accent-green' : 'text-accent-red'}>{inIsr ? 'YES' : 'NO'}</span>
                        </div>
                        <div className="flex justify-between">
                          <span className="text-dim">Replica LEO</span>
                          <span className="text-white">{leo}</span>
                        </div>
                        <div className="flex justify-between">
                          <span className="text-dim">Lag vs Leader</span>
                          <span className={lag > 0 ? 'text-accent-yellow' : 'text-accent-green'}>{lag}</span>
                        </div>
                      </div>
                    </div>
                  );
                })}
              </div>
            </div>
          )}

          {tab === 'segments' && (
            <div className="space-y-3">
              <div className="text-xs text-dim leading-relaxed bg-white/[0.02] border border-white/5 rounded-xl p-3">
                On disk, each partition is split into immutable <strong>Segment Files</strong> (`{String(partition.segments[0]?.baseOffset ?? 0).padStart(10, '0')}.log`), paired with a sparse offset index (`.index`) for O(log n) seeks and timestamp index (`.timeindex`). Every segment rolls after <strong>{topic.segmentSizeMessages} messages</strong> in this simulation.
              </div>
              <div className="grid grid-cols-1 md:grid-cols-2 gap-3">
                {partition.segments.map(seg => (
                  <div
                    key={seg.id}
                    className={`rounded-xl p-3.5 border font-mono text-[10px] ${
                      seg.isActive
                        ? 'bg-accent-blue/10 border-accent-blue/40'
                        : 'bg-black/40 border-white/10'
                    }`}
                  >
                    <div className="flex items-center justify-between mb-2">
                      <span className="font-bold text-white">
                        {String(seg.baseOffset).padStart(8, '0')}.log
                      </span>
                      <span
                        className={`text-[8px] uppercase px-1.5 py-0.5 rounded border ${
                          seg.isActive
                            ? 'bg-accent-green/15 border-accent-green/30 text-accent-green'
                            : 'bg-white/5 border-white/10 text-dim'
                        }`}
                      >
                        {seg.isActive ? 'ACTIVE (Writable)' : 'SEALED (Immutable)'}
                      </span>
                    </div>
                    <div className="flex justify-between text-dim mb-2">
                      <span>Offsets: {seg.baseOffset} → {Math.max(seg.baseOffset, seg.endOffset - 1)}</span>
                      <span>Size: {seg.sizeBytes} B</span>
                    </div>
                    {seg.compactedCount > 0 && (
                      <div className="text-accent-purple mb-2">Compacted {seg.compactedCount} older keys</div>
                    )}
                    <div className="bg-black/50 border border-white/5 rounded p-2">
                      <div className="text-[8px] text-dim uppercase mb-1">.index sparse entries ({seg.indexEntries.length})</div>
                      <div className="flex flex-wrap gap-1">
                        {seg.indexEntries.length === 0 ? (
                          <span className="text-dim">none yet</span>
                        ) : (
                          seg.indexEntries.map(e => (
                            <span key={e.offset} className="px-1.5 py-0.5 rounded bg-white/5 text-accent-blue">
                              off {e.offset}→{e.bytePosition}B
                            </span>
                          ))
                        )}
                      </div>
                    </div>
                  </div>
                ))}
              </div>
            </div>
          )}
        </div>
      </motion.div>
    </div>
  );
};
