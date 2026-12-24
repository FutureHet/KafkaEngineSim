import { BrokerNode as BrokerNodeType, ConsumerGroup, KafkaPartition } from '../types';
import { Crown, Power, RotateCw, Server, Wifi, WifiOff } from 'lucide-react';
import { PartitionChip } from './PartitionChip';
import { motion } from 'framer-motion';

interface BrokerNodeProps {
  broker: BrokerNodeType;
  replicas: { topicId: string; partition: KafkaPartition; isLeader: boolean }[];
  groups: ConsumerGroup[];
  canKill: boolean;
  onKill: () => void;
  onRestart: () => void;
  flashPartitionId?: number | null;
  onInspectPartition: (topicId: string, partitionId: number) => void;
}

export const BrokerNodeComponent: React.FC<BrokerNodeProps> = ({
  broker,
  replicas,
  groups,
  canKill,
  onKill,
  onRestart,
  flashPartitionId,
  onInspectPartition,
}) => {
  const isOnline = broker.status === 'online';
  const isCatchingUp = broker.status === 'catching-up';
  const leaderCount = replicas.filter(r => r.isLeader).length;
  const followerCount = replicas.length - leaderCount;

  return (
    <motion.div
      layout
      data-broker-id={broker.id}
      initial={{ opacity: 0, scale: 0.96 }}
      animate={{ opacity: 1, scale: 1 }}
      exit={{ opacity: 0, scale: 0.92 }}
      className={`glass-panel p-3.5 transition-all duration-300 ${
        isOnline
          ? 'border-white/10 hover:border-accent-purple/30'
          : isCatchingUp
            ? 'border-accent-yellow/40 bg-accent-yellow/[0.03]'
            : 'border-accent-red/30 bg-accent-red/[0.03] opacity-75'
      }`}
    >
      {/* Broker header */}
      <div className="flex items-center justify-between gap-2 mb-2.5">
        <div className="flex items-center gap-2.5 min-w-0">
          <div
            className={`p-2 rounded-lg shrink-0 ${
              isOnline ? 'bg-accent-purple/15' : isCatchingUp ? 'bg-accent-yellow/15' : 'bg-accent-red/15'
            }`}
          >
            <Server
              className={`w-4 h-4 ${
                isOnline ? 'text-accent-purple' : isCatchingUp ? 'text-accent-yellow' : 'text-accent-red'
              }`}
            />
          </div>
          <div className="min-w-0">
            <div className="flex items-center gap-1.5 flex-wrap">
              <span className="text-xs font-bold font-mono text-white/95">{broker.id}</span>
              {broker.isController && (
                <span className="flex items-center gap-1 text-[8px] font-bold uppercase tracking-widest text-accent-yellow bg-accent-yellow/10 px-1.5 py-0.5 rounded border border-accent-yellow/25">
                  <Crown className="w-2.5 h-2.5" /> Controller
                </span>
              )}
              <span className="text-[8px] font-mono text-dim px-1 py-0.5 rounded bg-white/[0.03] border border-white/5">
                {broker.rack}
              </span>
            </div>
            <div className="flex items-center gap-2 text-[9px] text-dim font-mono">
              <span>{broker.host}</span>
              <span>•</span>
              <span>{leaderCount}L / {followerCount}F</span>
            </div>
          </div>
        </div>

        <div className="flex items-center gap-1.5 shrink-0">
          <div
            className={`flex items-center gap-1 px-2 py-1 rounded text-[8px] font-bold uppercase tracking-wider border ${
              isOnline
                ? 'bg-accent-green/10 text-accent-green border-accent-green/20'
                : isCatchingUp
                  ? 'bg-accent-yellow/10 text-accent-yellow border-accent-yellow/25'
                  : 'bg-accent-red/10 text-accent-red border-accent-red/25'
            }`}
          >
            {isOnline ? <Wifi className="w-2.5 h-2.5" /> : <WifiOff className="w-2.5 h-2.5" />}
            {isOnline ? 'Online' : isCatchingUp ? 'Syncing' : 'Offline'}
          </div>

          {broker.status === 'offline' ? (
            <button
              onClick={onRestart}
              className="flex items-center gap-1 px-2 py-1 rounded-lg bg-accent-green/15 hover:bg-accent-green/25 border border-accent-green/30 text-accent-green text-[9px] font-bold uppercase transition-all"
              title="Restart broker and catch up replicas"
            >
              <RotateCw className="w-2.5 h-2.5" /> Start
            </button>
          ) : (
            <button
              onClick={onKill}
              disabled={!canKill}
              className="p-1.5 rounded-lg bg-accent-red/10 hover:bg-accent-red/25 border border-accent-red/20 text-accent-red transition-all disabled:opacity-30 disabled:cursor-not-allowed"
              title={canKill ? 'Simulate broker crash / network partition' : 'Cannot stop the last online broker'}
            >
              <Power className="w-3 h-3" />
            </button>
          )}
        </div>
      </div>

      {/* Mini host metrics when online */}
      {broker.status !== 'offline' && (
        <div className="grid grid-cols-3 gap-1.5 mb-2.5 text-[8px] font-mono">
          <div className="bg-black/35 border border-white/5 rounded px-2 py-1 flex justify-between">
            <span className="text-dim">CPU</span>
            <span className={broker.cpuLoad > 70 ? 'text-accent-red' : 'text-white/80'}>{broker.cpuLoad}%</span>
          </div>
          <div className="bg-black/35 border border-white/5 rounded px-2 py-1 flex justify-between">
            <span className="text-dim">IN</span>
            <span className="text-accent-blue">{broker.networkInRate}B/t</span>
          </div>
          <div className="bg-black/35 border border-white/5 rounded px-2 py-1 flex justify-between">
            <span className="text-dim">HIT</span>
            <span className="text-accent-green">{broker.pageCacheHits}</span>
          </div>
        </div>
      )}

      {/* Replicas grid */}
      {broker.status !== 'offline' ? (
        replicas.length === 0 ? (
          <div className="text-[10px] text-dim text-center py-3 border border-dashed border-white/10 rounded-lg">
            No replicas placed on this broker yet
          </div>
        ) : (
          <div className="grid grid-cols-1 sm:grid-cols-2 gap-2">
            {replicas.map(({ topicId, partition, isLeader }) => (
              <PartitionChip
                key={`${topicId}-${partition.id}`}
                partition={partition}
                brokerId={broker.id}
                isLeader={isLeader}
                groups={groups.filter(g => g.topicId === topicId)}
                flashed={isLeader && flashPartitionId === partition.id}
                onInspect={() => onInspectPartition(topicId, partition.id)}
              />
            ))}
          </div>
        )
      ) : (
        <div className="text-[10px] text-accent-red/80 text-center py-3 font-mono border border-dashed border-accent-red/20 rounded-lg">
          Fenced — click <span className="text-accent-green font-bold">Start</span> to rejoin & catch up ISR
        </div>
      )}
    </motion.div>
  );
};
