import { useState } from 'react';
import { simulator } from '../engine/KafkaSimulator';
import { AutoOffsetReset, RebalanceStrategy } from '../types';
import {
  Activity,
  CheckCheck,
  Cpu,
  Pause,
  Play,
  Plus,
  RefreshCw,
  Rewind,
  Trash2,
} from 'lucide-react';
import { AnimatePresence, motion } from 'framer-motion';

interface ConsumerViewProps {
  topicId: string;
  onUpdate: () => void;
}

export const ConsumerView: React.FC<ConsumerViewProps> = ({ topicId, onUpdate }) => {
  const groups = simulator.getGroupsForTopic(topicId);
  const [selectedGroupId, setSelectedGroupId] = useState<string>(groups[0]?.id ?? '');
  const [showNewGroup, setShowNewGroup] = useState(false);
  const [newGroupName, setNewGroupName] = useState('audit-group');
  const [newReset, setNewReset] = useState<AutoOffsetReset>('earliest');

  const activeGroup =
    groups.find(g => g.id === selectedGroupId) ?? groups[0] ?? null;

  const topic = simulator.topics.get(topicId);
  const topicPartitions = simulator.partitions.get(topicId) ?? [];

  const handleCreateGroup = () => {
    const created = simulator.createConsumerGroup(
      newGroupName,
      topicId,
      'cooperative-sticky',
      newReset
    );
    if (created) {
      simulator.addConsumer(created.id);
      setSelectedGroupId(created.id);
      setShowNewGroup(false);
      setNewGroupName(`group-${groups.length + 2}`);
      onUpdate();
    }
  };

  return (
    <div className="flex flex-col h-full text-xs">
      {/* Group Tabs + Create */}
      <div className="px-3 pt-3 pb-2 border-b border-white/5 space-y-2">
        <div className="flex items-center gap-1.5 flex-wrap">
          {groups.map(g => {
            const lag = simulator.getLag(topicId, g.id);
            const selected = activeGroup?.id === g.id;
            return (
              <button
                key={g.id}
                onClick={() => setSelectedGroupId(g.id)}
                className={`flex items-center gap-1.5 px-2.5 py-1 rounded-lg text-[9px] font-mono font-bold border transition-all ${
                  selected
                    ? 'bg-white/10 text-white border-white/25'
                    : 'bg-white/[0.02] text-dim border-white/5 hover:text-white/80'
                }`}
              >
                <span className="w-2 h-2 rounded-full" style={{ backgroundColor: g.color }} />
                <span>{g.id}</span>
                <span className={lag > 0 ? 'text-accent-yellow' : 'text-accent-green'}>{lag}</span>
              </button>
            );
          })}
          <button
            onClick={() => setShowNewGroup(v => !v)}
            className="flex items-center gap-1 px-2 py-1 rounded-lg text-[9px] font-bold uppercase tracking-wider text-accent-green bg-accent-green/10 border border-accent-green/25 hover:bg-accent-green/20 transition-all"
            title="Add independent consumer group (fan-out)"
          >
            <Plus className="w-2.5 h-2.5" /> Group
          </button>
        </div>

        {showNewGroup && (
          <div className="bg-black/50 border border-white/10 rounded-xl p-2.5 space-y-2">
            <div className="text-[9px] font-bold uppercase tracking-widest text-accent-green">
              New Consumer Group (Fan-Out)
            </div>
            <input
              type="text"
              value={newGroupName}
              onChange={(e) => setNewGroupName(e.target.value)}
              placeholder="billing-group"
              className="w-full bg-black/60 border border-white/10 rounded px-2.5 py-1.5 text-[11px] font-mono text-white focus:outline-none focus:border-accent-green/50"
            />
            <div className="flex items-center justify-between text-[9px]">
              <span className="text-dim uppercase font-bold">auto.offset.reset</span>
              <div className="flex gap-1">
                {(['earliest', 'latest'] as AutoOffsetReset[]).map(mode => (
                  <button
                    key={mode}
                    onClick={() => setNewReset(mode)}
                    className={`px-2 py-0.5 rounded font-mono border ${
                      newReset === mode
                        ? 'bg-accent-green/20 border-accent-green/40 text-accent-green'
                        : 'border-white/10 text-dim'
                    }`}
                  >
                    {mode}
                  </button>
                ))}
              </div>
            </div>
            <button
              onClick={handleCreateGroup}
              className="w-full py-1.5 rounded-lg bg-accent-green/20 hover:bg-accent-green/30 border border-accent-green/30 text-accent-green text-[10px] font-bold uppercase tracking-wider"
            >
              Create & Subscribe
            </button>
          </div>
        )}
      </div>

      {/* Group Settings Bar */}
      {activeGroup && (
        <div className="px-3 py-2 border-b border-white/5 bg-white/[0.015] space-y-2">
          <div className="flex items-center justify-between text-[9px]">
            <div className="flex items-center gap-1.5">
              <span
                className={`px-1.5 py-0.5 rounded font-mono font-bold border ${
                  activeGroup.state === 'PreparingRebalance'
                    ? 'bg-accent-yellow/20 border-accent-yellow/40 text-accent-yellow animate-pulse'
                    : activeGroup.state === 'Empty'
                      ? 'bg-accent-red/15 border-accent-red/30 text-accent-red'
                      : 'bg-accent-green/10 border-accent-green/25 text-accent-green'
                }`}
              >
                {activeGroup.state}
              </span>
              <span className="font-mono text-dim">Gen {activeGroup.generationId}</span>
            </div>
            <span className="font-mono text-dim">coord: {activeGroup.coordinatorBrokerId}</span>
          </div>

          <div className="flex items-center gap-1.5">
            <select
              value={activeGroup.rebalanceStrategy}
              onChange={(e) => {
                simulator.setGroupStrategy(activeGroup.id, e.target.value as RebalanceStrategy);
                onUpdate();
              }}
              className="flex-1 bg-black/50 border border-white/10 rounded px-2 py-1 text-[9px] font-mono text-white/80 focus:outline-none"
              title="Partition assignment rebalance strategy"
            >
              <option value="cooperative-sticky" className="bg-[#0d1117]">Cooperative Sticky</option>
              <option value="round-robin" className="bg-[#0d1117]">Round-Robin (Eager)</option>
              <option value="range" className="bg-[#0d1117]">Range (Eager)</option>
            </select>
            <button
              onClick={() => {
                simulator.seekGroupOffsets(activeGroup.id, 'earliest');
                onUpdate();
              }}
              className="flex items-center gap-1 px-2 py-1 rounded bg-white/[0.04] hover:bg-accent-yellow/15 border border-white/10 text-white/70 hover:text-accent-yellow text-[9px] font-bold"
              title="Rewind all offsets to earliest (replay history)"
            >
              <Rewind className="w-2.5 h-2.5" /> 0
            </button>
            <button
              onClick={() => {
                const anyPaused = activeGroup.members.some(m => m.status === 'paused');
                simulator.toggleAllConsumersPause(activeGroup.id, !anyPaused);
                onUpdate();
              }}
              className="p-1 rounded bg-white/[0.04] hover:bg-white/10 border border-white/10 text-white/70"
              title="Pause / Resume all consumers in group"
            >
              {activeGroup.members.some(m => m.status === 'paused') ? (
                <Play className="w-2.5 h-2.5 text-accent-green fill-current" />
              ) : (
                <Pause className="w-2.5 h-2.5 text-accent-yellow" />
              )}
            </button>
          </div>

          <div className="flex items-center justify-between text-[9px]">
            <label className="flex items-center gap-1.5 text-dim cursor-pointer">
              <input
                type="checkbox"
                checked={activeGroup.autoCommit}
                onChange={(e) => {
                  activeGroup.autoCommit = e.target.checked;
                  onUpdate();
                }}
                className="accent-accent-green"
              />
              enable.auto.commit
            </label>
            {!activeGroup.autoCommit && (
              <button
                onClick={() => {
                  simulator.commitGroupOffsets(activeGroup.id);
                  onUpdate();
                }}
                className="flex items-center gap-1 px-2 py-0.5 rounded bg-accent-green/15 border border-accent-green/30 text-accent-green font-bold"
              >
                <CheckCheck className="w-2.5 h-2.5" /> Commit
              </button>
            )}
          </div>
        </div>
      )}

      {/* Consumer Members List */}
      <div className="flex-1 space-y-2.5 overflow-y-auto p-3 custom-scrollbar">
        <AnimatePresence mode="popLayout">
          {!activeGroup || activeGroup.members.length === 0 ? (
            <motion.div
              initial={{ opacity: 0 }}
              animate={{ opacity: 1 }}
              className="flex flex-col items-center justify-center opacity-60 border border-dashed border-white/10 rounded-xl p-6 text-center"
            >
              <Cpu className="w-7 h-7 mb-2 stroke-1 text-accent-yellow" />
              <p className="text-[11px] font-bold uppercase tracking-wider">No active consumers</p>
              <p className="text-[10px] text-dim mt-1">
                Topic lag is still tracked ({activeGroup ? simulator.getLag(topicId, activeGroup.id) : 0}) via __consumer_offsets.
              </p>
            </motion.div>
          ) : (
            activeGroup.members.map(member => {
              const isIdle = member.assignedPartitions.length === 0;
              return (
                <motion.div
                  key={member.id}
                  layout
                  data-consumer-id={member.id}
                  initial={{ x: 16, opacity: 0 }}
                  animate={{ x: 0, opacity: 1 }}
                  exit={{ x: -16, opacity: 0 }}
                  className={`bg-black/40 border rounded-xl p-3 transition-all ${
                    isIdle
                      ? 'border-accent-yellow/30 bg-accent-yellow/[0.03]'
                      : member.status === 'paused'
                        ? 'border-white/10 opacity-70'
                        : member.status === 'rebalancing'
                          ? 'border-accent-yellow/50'
                          : 'border-white/10 hover:border-accent-green/30'
                  }`}
                >
                  <div className="flex justify-between items-center mb-2">
                    <div className="flex items-center gap-2">
                      <div className="p-1.5 rounded-lg bg-accent-green/10">
                        <Cpu className="w-3 h-3" style={{ color: activeGroup.color }} />
                      </div>
                      <div>
                        <div className="text-[11px] font-bold font-mono text-white/95">{member.id}</div>
                        <div className="text-[8px] font-mono text-dim">{member.recordsConsumed} read</div>
                      </div>
                    </div>

                    <div className="flex items-center gap-1">
                      <span
                        className={`text-[8px] font-bold uppercase px-1.5 py-0.5 rounded border ${
                          isIdle
                            ? 'bg-accent-yellow/10 text-accent-yellow border-accent-yellow/30'
                            : member.status === 'paused'
                              ? 'bg-white/5 text-dim border-white/10'
                              : member.status === 'rebalancing'
                                ? 'bg-accent-yellow/15 text-accent-yellow border-accent-yellow/30 animate-pulse'
                                : 'bg-accent-green/10 text-accent-green border-accent-green/25'
                        }`}
                      >
                        {isIdle ? 'Idle' : member.status}
                      </span>
                      <button
                        onClick={() => {
                          simulator.toggleConsumerPause(activeGroup.id, member.id);
                          onUpdate();
                        }}
                        className="p-1 rounded bg-white/[0.04] hover:bg-white/10 border border-white/10 text-white/70"
                        title={member.status === 'paused' ? 'Resume polling' : 'Pause polling'}
                      >
                        {member.status === 'paused' ? (
                          <Play className="w-2.5 h-2.5 text-accent-green fill-current" />
                        ) : (
                          <Pause className="w-2.5 h-2.5" />
                        )}
                      </button>
                      <button
                        onClick={() => {
                          simulator.pollGroupOnce(activeGroup.id, 1);
                          onUpdate();
                        }}
                        className="p-1 rounded bg-accent-green/10 hover:bg-accent-green/25 border border-accent-green/20 text-accent-green"
                        title="Trigger real single poll() fetch"
                      >
                        <RefreshCw className="w-2.5 h-2.5" />
                      </button>
                      <button
                        onClick={() => {
                          simulator.removeConsumer(activeGroup.id, member.id);
                          onUpdate();
                        }}
                        className="p-1 rounded bg-accent-red/10 hover:bg-accent-red/25 border border-accent-red/20 text-accent-red"
                        title="Remove consumer & trigger rebalance"
                      >
                        <Trash2 className="w-2.5 h-2.5" />
                      </button>
                    </div>
                  </div>

                  {/* Per-Partition Offsets */}
                  {isIdle ? (
                    <div className="text-[9px] text-accent-yellow/90 bg-accent-yellow/5 border border-accent-yellow/20 rounded-lg px-2.5 py-2 leading-relaxed">
                      <strong>Idle:</strong> Max parallelism in a consumer group equals the partition count ({topic?.partitions ?? 0}). Add partitions to activate this consumer.
                    </div>
                  ) : (
                    <div className="space-y-1">
                      {member.assignedPartitions.map(pId => {
                        const part = topicPartitions[pId];
                        const committed = activeGroup.committedOffsets[pId] ?? 0;
                        const live = activeGroup.livePositions[pId] ?? 0;
                        const hw = part?.highWatermark ?? 0;
                        const lag = Math.max(0, hw - committed);
                        return (
                          <div
                            key={pId}
                            className="flex items-center justify-between text-[9px] font-mono bg-white/[0.03] border border-white/5 rounded px-2 py-1"
                          >
                            <span className="font-bold text-accent-blue">P-{pId}</span>
                            <span className="text-white/75">
                              off {live}
                              {!activeGroup.autoCommit && live !== committed && (
                                <span className="text-accent-yellow"> (cmt {committed})</span>
                              )}
                              <span className="text-dim">/{hw}</span>
                            </span>
                            <span className={lag > 0 ? 'text-accent-yellow font-bold' : 'text-accent-green'}>
                              lag {lag}
                            </span>
                          </div>
                        );
                      })}
                    </div>
                  )}
                </motion.div>
              );
            })
          )}
        </AnimatePresence>
      </div>

      {/* Add Consumer Button */}
      {activeGroup && (
        <div className="p-3 border-t border-white/5">
          <button
            onClick={() => {
              simulator.addConsumer(activeGroup.id);
              onUpdate();
            }}
            className="w-full bg-accent-green/10 border border-accent-green/30 hover:bg-accent-green/20 text-accent-green hover:text-white p-2.5 rounded-xl font-bold uppercase tracking-widest transition-all text-[10px] flex items-center justify-center gap-2"
          >
            <Activity className="w-3.5 h-3.5" />
            Add Consumer to {activeGroup.id}
          </button>
        </div>
      )}
    </div>
  );
};
