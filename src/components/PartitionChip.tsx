import { ConsumerGroup, KafkaPartition } from '../types';
import { AlertCircle, HardDrive, Shield } from 'lucide-react';
import { motion } from 'framer-motion';

interface PartitionChipProps {
  partition: KafkaPartition;
  brokerId: string;
  isLeader: boolean;
  groups: ConsumerGroup[];
  flashed?: boolean;
  onInspect: () => void;
}

export const PartitionChip: React.FC<PartitionChipProps> = ({
  partition,
  brokerId,
  isLeader,
  groups,
  flashed,
  onInspect,
}) => {
  const replicaLeo = partition.replicaLEO[brokerId] ?? partition.baseOffset;
  const lagBehindLeader = Math.max(0, partition.logEndOffset - replicaLeo);
  const uncommitted = Math.max(0, partition.logEndOffset - partition.highWatermark);
  const inIsr = partition.isrBrokerIds.includes(brokerId);
  const span = Math.max(1, partition.logEndOffset - partition.baseOffset);

  const hwPercent = Math.min(100, Math.max(0, ((partition.highWatermark - partition.baseOffset) / span) * 100));
  const repPercent = Math.min(100, Math.max(0, ((replicaLeo - partition.baseOffset) / span) * 100));

  const borderClass =
    partition.status === 'offline'
      ? 'border-accent-red/50 bg-accent-red/5'
      : isLeader
        ? 'border-accent-blue/25 bg-black/50 hover:border-accent-blue/60'
        : inIsr
          ? 'border-white/10 bg-black/35 hover:border-accent-purple/40'
          : 'border-accent-yellow/35 bg-accent-yellow/5';

  return (
    <motion.button
      type="button"
      onClick={onInspect}
      animate={
        flashed
          ? {
              boxShadow: [
                '0 0 0px rgba(0,210,255,0)',
                '0 0 18px rgba(0,210,255,0.55)',
                '0 0 0px rgba(0,210,255,0)',
              ],
            }
          : {}
      }
      transition={{ duration: 0.45 }}
      className={`w-full text-left rounded-lg p-2.5 border transition-all cursor-pointer group ${borderClass}`}
      title="Click to inspect append-only log, segments, and replica lag"
    >
      {/* Header row */}
      <div className="flex items-center justify-between gap-2 mb-1.5">
        <div className="flex items-center gap-1.5 min-w-0">
          <HardDrive className={`w-3 h-3 shrink-0 ${isLeader ? 'text-accent-blue' : 'text-accent-purple/80'}`} />
          <span className="text-[10px] font-bold font-mono text-white/90 truncate">
            {isLeader ? 'L' : 'F'}-{partition.id}
          </span>
          {isLeader && (
            <span className="text-[9px] text-accent-yellow font-bold" title={`Leader epoch ${partition.leaderEpoch}`}>
              ★
            </span>
          )}
          <span
            className={`text-[8px] font-mono px-1 py-0.2 rounded border ${
              partition.status === 'offline'
                ? 'border-accent-red/40 text-accent-red bg-accent-red/10'
                : inIsr
                  ? 'border-accent-green/25 text-accent-green/90 bg-accent-green/5'
                  : 'border-accent-yellow/40 text-accent-yellow bg-accent-yellow/10'
            }`}
          >
            {partition.status === 'offline' ? 'OFFLINE' : inIsr ? 'ISR' : `SYNC -${lagBehindLeader}`}
          </span>
        </div>

        <div className="flex items-center gap-2 text-[9px] font-mono text-dim shrink-0">
          <span>
            LEO <span className="text-white/80">{replicaLeo}</span>
          </span>
          {isLeader && (
            <span>
              HW <span className={uncommitted > 0 ? 'text-accent-yellow' : 'text-accent-green'}>{partition.highWatermark}</span>
            </span>
          )}
        </div>
      </div>

      {/* Log Fill Bar with HW marker and consumer group pins */}
      <div className="relative h-3.5 rounded bg-black/70 border border-white/10 overflow-hidden">
        {partition.logEndOffset === 0 ? (
          <div className="absolute inset-0 flex items-center justify-center">
            <span className="text-[7px] text-dim font-mono uppercase tracking-widest">empty log</span>
          </div>
        ) : (
          <>
            {/* Replicated range on this broker */}
            <div
              className={`absolute left-0 top-0 h-full transition-all duration-200 ${
                isLeader ? 'bg-accent-blue/35' : inIsr ? 'bg-accent-purple/30' : 'bg-accent-yellow/30'
              }`}
              style={{ width: `${repPercent}%` }}
            />
            {/* High Watermark committed zone */}
            {isLeader && (
              <>
                <div
                  className="absolute left-0 top-0 h-full bg-accent-green/25 transition-all duration-200"
                  style={{ width: `${hwPercent}%` }}
                />
                <div
                  className="absolute top-0 bottom-0 w-0.5 bg-accent-green shadow-[0_0_6px_#00ffaa]"
                  style={{ left: `${hwPercent}%` }}
                  title={`High Watermark: ${partition.highWatermark}`}
                />
              </>
            )}
            {/* Consumer group offset pins */}
            {isLeader &&
              groups.map(group => {
                const off = group.committedOffsets[partition.id] ?? partition.baseOffset;
                const pct = Math.min(100, Math.max(0, ((off - partition.baseOffset) / span) * 100));
                return (
                  <div
                    key={group.id}
                    className="absolute top-0 bottom-0 w-1 transition-all duration-200"
                    style={{ left: `calc(${pct}% - 2px)`, backgroundColor: group.color }}
                    title={`${group.id} @ offset ${off}`}
                  />
                );
              })}
          </>
        )}
      </div>

      {/* Footer row */}
      <div className="mt-1.5 flex items-center justify-between text-[8px] font-mono text-dim">
        <div className="flex items-center gap-1.5">
          {partition.status === 'offline' ? (
            <span className="flex items-center gap-1 text-accent-red">
              <AlertCircle className="w-2.5 h-2.5" /> No leader
            </span>
          ) : isLeader ? (
            <span className="flex items-center gap-1 text-white/60">
              <Shield className="w-2.5 h-2.5 text-accent-purple" />
              ISR {partition.isrBrokerIds.length}/{partition.replicaBrokerIds.length}
            </span>
          ) : (
            <span className="text-dim">Follower of {partition.leaderBrokerId ?? 'none'}</span>
          )}
        </div>
        <div className="flex items-center gap-1.5 truncate max-w-[140px]">
          {isLeader &&
            groups.map(group => {
              const owner = group.members.find(m => m.assignedPartitions.includes(partition.id));
              const off = group.committedOffsets[partition.id] ?? partition.baseOffset;
              const lag = Math.max(0, partition.highWatermark - off);
              return (
                <span key={group.id} className="flex items-center gap-0.5" title={`${group.id}: ${owner?.id ?? 'unassigned'} @${off} (lag ${lag})`}>
                  <span className="w-1.5 h-1.5 rounded-full" style={{ backgroundColor: group.color }} />
                  <span className={lag > 0 ? 'text-accent-yellow' : 'text-white/60'}>{lag}</span>
                </span>
              );
            })}
        </div>
      </div>
    </motion.button>
  );
};
