import { useState } from 'react';
import { simulator } from '../engine/KafkaSimulator';
import { InternalsTab } from '../types';
import {
  Activity,
  ArrowRight,
  Cpu,
  Crown,
  Database,
  HardDrive,
  Network,
  Search,
  Sparkles,
} from 'lucide-react';

interface InternalsViewProps {
  activeTab: InternalsTab;
  onTabChange: (tab: InternalsTab) => void;
  topicId: string;
  onInspectPartition: (topicId: string, partitionId: number) => void;
  onUpdate: () => void;
}

export const InternalsView: React.FC<InternalsViewProps> = ({
  activeTab,
  onTabChange,
  topicId,
  onInspectPartition,
  onUpdate,
}) => {
  const [rpcFilter, setRpcFilter] = useState<string>('ALL');
  const [lookupOffset, setLookupOffset] = useState<number>(0);

  const partitions = simulator.partitions.get(topicId) ?? [];
  const topic = simulator.topics.get(topicId);
  const pipeline = simulator.getPipelineSnapshot();
  const controllerId = simulator.getControllerId();

  const filteredRpcs =
    rpcFilter === 'ALL'
      ? simulator.rpcLog
      : simulator.rpcLog.filter(r => r.apiName === rpcFilter);

  const rpcNames = ['ALL', 'Produce', 'Fetch', 'Metadata', 'JoinGroup', 'SyncGroup', 'OffsetCommit', 'LeaderAndIsr', 'RaftAppend', 'RaftVote'];

  return (
    <div className="flex-1 flex flex-col overflow-hidden p-4 lg:p-6 gap-4">
      {/* Sub-navigation */}
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="flex flex-wrap gap-1.5 bg-white/[0.03] border border-white/10 p-1 rounded-xl">
          {(
            [
              { id: 'kraft', label: 'KRaft Control Plane', icon: Crown },
              { id: 'storage', label: 'Storage & Compaction', icon: HardDrive },
              { id: 'pipeline', label: 'Network & Page Cache', icon: Cpu },
              { id: 'protocol', label: 'Wire RPC & Coordinator', icon: Network },
            ] as { id: InternalsTab; label: string; icon: React.ComponentType<{ className?: string }> }[]
          ).map(t => (
            <button
              key={t.id}
              onClick={() => onTabChange(t.id)}
              className={`flex items-center gap-1.5 px-3 py-1.5 rounded-lg text-[10px] font-bold uppercase tracking-wider transition-all ${
                activeTab === t.id
                  ? 'bg-accent-purple/20 text-accent-purple border border-accent-purple/35'
                  : 'text-dim hover:text-white/80'
              }`}
            >
              <t.icon className="w-3.5 h-3.5" /> {t.label}
            </button>
          ))}
        </div>

        {/* Cluster Internal Knobs */}
        <div className="flex flex-wrap items-center gap-3 text-[10px] font-mono bg-black/40 border border-white/10 rounded-xl px-3 py-1.5">
          <label className="flex items-center gap-2 text-dim">
            Replication Delay:
            <input
              type="range"
              min={0}
              max={6}
              value={simulator.config.replicationDelayTicks}
              onChange={(e) => {
                simulator.config.replicationDelayTicks = Number(e.target.value);
                onUpdate();
              }}
              className="w-16 accent-accent-purple"
            />
            <span className="text-white">{simulator.config.replicationDelayTicks}t</span>
          </label>
          <div className="w-px h-4 bg-white/10" />
          <label className="flex items-center gap-1.5 text-dim cursor-pointer">
            <input
              type="checkbox"
              checked={simulator.config.uncleanLeaderElection}
              onChange={(e) => {
                simulator.config.uncleanLeaderElection = e.target.checked;
                onUpdate();
              }}
              className="accent-accent-red"
            />
            unclean.leader.election
          </label>
        </div>
      </div>

      {/* Body */}
      <div className="flex-1 overflow-y-auto custom-scrollbar space-y-4">
        {/* 1. KRaft Control Plane */}
        {activeTab === 'kraft' && (
          <div className="grid grid-cols-1 lg:grid-cols-5 gap-4">
            <div className="lg:col-span-2 glass-panel p-4 space-y-4">
              <div>
                <h3 className="text-xs font-bold uppercase tracking-widest text-accent-yellow flex items-center gap-2">
                  <Crown className="w-4 h-4" /> KRaft Metadata Quorum
                </h3>
                <p className="text-[11px] text-dim mt-1 leading-relaxed">
                  Modern Kafka removes ZooKeeper. Cluster metadata (brokers, topics, leaders, ISRs) lives inside an internal replicated Raft log (<code className="text-accent-purple">@metadata</code>).
                </p>
              </div>

              <div className="grid grid-cols-2 gap-2.5 text-xs font-mono">
                <div className="bg-black/40 border border-white/10 rounded-xl p-3">
                  <div className="text-[9px] text-dim uppercase">Raft Term</div>
                  <div className="text-xl font-bold text-accent-purple">{simulator.kraftTerm}</div>
                </div>
                <div className="bg-black/40 border border-white/10 rounded-xl p-3">
                  <div className="text-[9px] text-dim uppercase">Active Controller</div>
                  <div className="text-base font-bold text-accent-yellow mt-0.5">{controllerId}</div>
                </div>
              </div>

              <div className="space-y-2">
                {simulator.brokers.map(b => (
                  <div
                    key={b.id}
                    className={`flex items-center justify-between p-2.5 rounded-xl border text-[10px] font-mono ${
                      b.isController
                        ? 'bg-accent-yellow/10 border-accent-yellow/35'
                        : b.status === 'offline'
                          ? 'bg-accent-red/5 border-accent-red/25 opacity-60'
                          : 'bg-black/40 border-white/10'
                    }`}
                  >
                    <div className="flex items-center gap-2">
                      <span className="font-bold text-white">{b.id}</span>
                      <span className="text-dim">{b.rack}</span>
                    </div>
                    <div className="flex items-center gap-2">
                      <span className={b.status === 'offline' ? 'text-accent-red' : 'text-accent-green'}>
                        {b.isController ? '★ LEADER' : b.status === 'offline' ? 'FENCED' : 'VOTER'}
                      </span>
                      {b.status === 'offline' ? (
                        <button
                          onClick={() => { simulator.restartBroker(b.id); onUpdate(); }}
                          className="text-accent-green hover:underline"
                        >
                          Start
                        </button>
                      ) : (
                        <button
                          disabled={simulator.getReachableBrokers().length <= 1}
                          onClick={() => { simulator.killBroker(b.id); onUpdate(); }}
                          className="text-accent-red hover:underline disabled:opacity-30"
                        >
                          Kill
                        </button>
                      )}
                    </div>
                  </div>
                ))}
              </div>
            </div>

            <div className="lg:col-span-3 glass-panel p-4 flex flex-col max-h-[520px]">
              <h3 className="text-xs font-bold uppercase tracking-widest text-accent-purple mb-3 flex items-center gap-2">
                <Database className="w-4 h-4" /> __cluster_metadata (@metadata) Log
              </h3>
              <div className="flex-1 overflow-y-auto custom-scrollbar space-y-1.5 font-mono text-[10px]">
                {simulator.kraftMetadataLog.map(rec => (
                  <div
                    key={rec.offset}
                    className="flex items-start gap-2.5 px-3 py-2 rounded-lg bg-black/40 border border-white/5"
                  >
                    <span className="text-accent-blue font-bold shrink-0">@{rec.offset}</span>
                    <span className="text-accent-purple shrink-0">T{rec.term}</span>
                    <span className="text-accent-yellow shrink-0 font-bold">{rec.type}</span>
                    <span className="text-white/80 break-words">{rec.summary}</span>
                  </div>
                ))}
              </div>
            </div>
          </div>
        )}

        {/* 2. Storage & Compaction */}
        {activeTab === 'storage' && (
          <div className="space-y-4">
            <div className="glass-panel p-4 flex flex-wrap items-center justify-between gap-4">
              <div>
                <h3 className="text-xs font-bold uppercase tracking-widest text-accent-blue flex items-center gap-2">
                  <HardDrive className="w-4 h-4" /> On-Disk Log Segments — {topic?.name}
                </h3>
                <p className="text-[11px] text-dim mt-1">
                  Sequential disk appends give Kafka massive throughput. Sparse `.index` files let consumers seek straight to an offset in O(log n).
                </p>
              </div>
              <div className="flex items-center gap-2 font-mono text-[10px] bg-black/50 border border-white/10 rounded-xl px-3 py-2">
                <Search className="w-3.5 h-3.5 text-accent-blue" />
                <span className="text-dim">Seek offset:</span>
                <input
                  type="number"
                  min={0}
                  value={lookupOffset}
                  onChange={(e) => setLookupOffset(Math.max(0, Number(e.target.value)))}
                  className="w-14 bg-white/5 border border-white/10 rounded px-1.5 py-0.5 text-white focus:outline-none"
                />
              </div>
            </div>

            <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
              {partitions.map(part => (
                <div key={part.id} className="glass-panel p-4 space-y-3">
                  <div className="flex items-center justify-between">
                    <button
                      onClick={() => onInspectPartition(topicId, part.id)}
                      className="text-xs font-mono font-bold text-accent-blue hover:underline"
                    >
                      {topicId}/P-{part.id} (LEO {part.logEndOffset})
                    </button>
                    <button
                      onClick={() => {
                        simulator.compactPartition(topicId, part.id);
                        onUpdate();
                      }}
                      className="flex items-center gap-1 px-2 py-1 rounded-lg bg-accent-purple/15 hover:bg-accent-purple/25 border border-accent-purple/30 text-accent-purple text-[9px] font-bold uppercase"
                    >
                      <Sparkles className="w-3 h-3" /> Compact
                    </button>
                  </div>

                  <div className="grid grid-cols-1 sm:grid-cols-2 gap-2">
                    {part.segments.map(seg => {
                      const matchesSeek =
                        lookupOffset >= seg.baseOffset && lookupOffset < seg.endOffset;
                      const closestIndex = [...seg.indexEntries]
                        .filter(e => e.offset <= lookupOffset)
                        .pop();
                      return (
                        <div
                          key={seg.id}
                          className={`rounded-xl p-2.5 border font-mono text-[9px] transition-all ${
                            matchesSeek
                              ? 'bg-accent-green/10 border-accent-green/50 shadow-[0_0_12px_rgba(0,255,170,0.2)]'
                              : seg.isActive
                                ? 'bg-accent-blue/5 border-accent-blue/30'
                                : 'bg-black/40 border-white/10'
                          }`}
                        >
                          <div className="flex justify-between items-center mb-1">
                            <span className="font-bold text-white">
                              {String(seg.baseOffset).padStart(6, '0')}.log
                            </span>
                            <span className={seg.isActive ? 'text-accent-blue' : 'text-dim'}>
                              {seg.isActive ? 'ACTIVE' : 'SEALED'}
                            </span>
                          </div>
                          <div className="text-dim">
                            offsets {seg.baseOffset}–{Math.max(seg.baseOffset, seg.endOffset - 1)} • {seg.sizeBytes}B
                          </div>
                          {matchesSeek && closestIndex && (
                            <div className="mt-1.5 text-accent-green bg-black/40 px-2 py-1 rounded border border-accent-green/25">
                              .index hit: start scan @ off {closestIndex.offset} ({closestIndex.bytePosition}B)
                            </div>
                          )}
                        </div>
                      );
                    })}
                  </div>
                </div>
              ))}
            </div>
          </div>
        )}

        {/* 3. Network & Page Cache Pipeline */}
        {activeTab === 'pipeline' && (
          <div className="space-y-4">
            <div className="glass-panel p-5">
              <h3 className="text-xs font-bold uppercase tracking-widest text-accent-blue mb-1 flex items-center gap-2">
                <Cpu className="w-4 h-4" /> Broker Request & Zero-Copy Pipeline
              </h3>
              <p className="text-[11px] text-dim mb-5">
                Why is Kafka fast? Writes append sequentially to the OS Page Cache, and reads stream straight from Page Cache → Network NIC via Linux <code className="text-accent-green">sendfile()</code> zero-copy — skipping the JVM heap entirely.
              </p>

              <div className="grid grid-cols-1 md:grid-cols-2 xl:grid-cols-7 gap-2.5 items-stretch">
                {pipeline.map((st, idx) => (
                  <div key={st.stage} className="flex items-center gap-1.5">
                    <div
                      className={`flex-1 h-full rounded-xl p-3 border flex flex-col justify-between transition-all ${
                        st.activeCount > 0
                          ? 'bg-accent-blue/10 border-accent-blue/35'
                          : 'bg-black/40 border-white/10'
                      }`}
                    >
                      <div>
                        <div className="text-[10px] font-bold text-white leading-tight">{st.label}</div>
                        <div className="text-[8px] font-mono text-accent-purple mt-0.5">{st.sublabel}</div>
                      </div>
                      <div className="my-2.5 flex items-baseline gap-1 font-mono">
                        <span className="text-xl font-bold text-accent-green">{st.activeCount}</span>
                        <span className="text-[8px] text-dim">active</span>
                      </div>
                      <p className="text-[9px] text-dim leading-snug">{st.detail}</p>
                    </div>
                    {idx < pipeline.length - 1 && (
                      <ArrowRight className="w-4 h-4 text-white/25 shrink-0 hidden xl:block" />
                    )}
                  </div>
                ))}
              </div>
            </div>

            {/* Traditional vs Zero-Copy comparison */}
            <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
              <div className="glass-panel p-4 border-accent-red/20">
                <div className="text-[10px] font-bold uppercase tracking-widest text-accent-red mb-2">
                  Traditional Read Path (4 copies, 4 context switches)
                </div>
                <div className="flex flex-wrap items-center gap-2 text-[10px] font-mono text-white/75">
                  <span className="px-2 py-1 rounded bg-white/5 border border-white/10">Disk</span> →
                  <span className="px-2 py-1 rounded bg-white/5 border border-white/10">Kernel Buffer</span> →
                  <span className="px-2 py-1 rounded bg-accent-red/15 border border-accent-red/30 text-accent-red">JVM User Heap</span> →
                  <span className="px-2 py-1 rounded bg-white/5 border border-white/10">Socket Buffer</span> →
                  <span className="px-2 py-1 rounded bg-white/5 border border-white/10">NIC</span>
                </div>
              </div>
              <div className="glass-panel p-4 border-accent-green/25">
                <div className="text-[10px] font-bold uppercase tracking-widest text-accent-green mb-2">
                  Kafka Zero-Copy sendfile() (2 DMA transfers, 0 CPU copies)
                </div>
                <div className="flex flex-wrap items-center gap-2 text-[10px] font-mono text-white/85">
                  <span className="px-2 py-1 rounded bg-white/5 border border-white/10">Disk</span> →
                  <span className="px-2 py-1 rounded bg-accent-green/15 border border-accent-green/35 text-accent-green">OS Page Cache</span> →
                  <span className="px-2 py-1 rounded bg-accent-blue/15 border border-accent-blue/35 text-accent-blue">NIC (DMA)</span>
                </div>
                <div className="text-[9px] font-mono text-dim mt-2">
                  Live total Page Cache hits across cluster:{' '}
                  <strong className="text-accent-green">
                    {simulator.brokers.reduce((a, b) => a + b.pageCacheHits, 0)}
                  </strong>
                </div>
              </div>
            </div>
          </div>
        )}

        {/* 4. Wire Protocol & Coordinator */}
        {activeTab === 'protocol' && (
          <div className="grid grid-cols-1 lg:grid-cols-3 gap-4">
            <div className="lg:col-span-2 glass-panel p-4 flex flex-col max-h-[540px]">
              <div className="flex flex-wrap items-center justify-between gap-2 mb-3">
                <h3 className="text-xs font-bold uppercase tracking-widest text-accent-blue flex items-center gap-2">
                  <Activity className="w-4 h-4" /> Kafka Wire Protocol RPC Trace
                </h3>
                <div className="flex flex-wrap gap-1">
                  {rpcNames.map(name => (
                    <button
                      key={name}
                      onClick={() => setRpcFilter(name)}
                      className={`px-1.5 py-0.5 rounded text-[8px] font-mono font-bold border ${
                        rpcFilter === name
                          ? 'bg-accent-blue/20 border-accent-blue/40 text-accent-blue'
                          : 'border-white/10 text-dim hover:text-white/80'
                      }`}
                    >
                      {name}
                    </button>
                  ))}
                </div>
              </div>

              <div className="flex-1 overflow-y-auto custom-scrollbar space-y-1 font-mono text-[10px]">
                {filteredRpcs.map(rpc => (
                  <div
                    key={rpc.id}
                    className={`flex items-center gap-2 px-2.5 py-1.5 rounded border ${
                      rpc.status === 'ERR'
                        ? 'bg-accent-red/10 border-accent-red/30'
                        : 'bg-black/40 border-white/5'
                    }`}
                  >
                    <span className="text-dim shrink-0">#{rpc.correlationId}</span>
                    <span
                      className={`px-1.5 py-0.2 rounded font-bold shrink-0 text-[9px] ${
                        rpc.apiName === 'Produce'
                          ? 'bg-accent-blue/15 text-accent-blue'
                          : rpc.apiName === 'Fetch'
                            ? 'bg-accent-green/15 text-accent-green'
                            : rpc.apiName.startsWith('Raft')
                              ? 'bg-accent-purple/15 text-accent-purple'
                              : 'bg-accent-yellow/15 text-accent-yellow'
                      }`}
                    >
                      {rpc.apiName}
                    </span>
                    <span className="text-white/60 shrink-0">{rpc.from} → {rpc.to}</span>
                    <span className="text-white/90 truncate flex-1">{rpc.summary}</span>
                    <span className={rpc.status === 'ERR' ? 'text-accent-red font-bold' : 'text-dim'}>
                      {rpc.status === 'ERR' ? 'ERR' : `${rpc.latencyMs}ms`}
                    </span>
                  </div>
                ))}
              </div>
            </div>

            <div className="glass-panel p-4 space-y-3">
              <h3 className="text-xs font-bold uppercase tracking-widest text-accent-green">
                __consumer_offsets Topic
              </h3>
              <p className="text-[10px] text-dim leading-relaxed">
                Kafka stores each group&apos;s committed offsets as compacted records inside the internal <code className="text-accent-green">__consumer_offsets</code> topic on its assigned Group Coordinator broker.
              </p>
              <div className="space-y-2.5 font-mono text-[10px]">
                {Array.from(simulator.consumerGroups.values()).map(g => (
                  <div key={g.id} className="bg-black/40 border border-white/10 rounded-xl p-3 space-y-1.5">
                    <div className="flex items-center justify-between">
                      <span className="font-bold flex items-center gap-1.5">
                        <span className="w-2 h-2 rounded-full" style={{ backgroundColor: g.color }} />
                        {g.id}
                      </span>
                      <span className="text-dim">{g.coordinatorBrokerId}</span>
                    </div>
                    <div className="text-[9px] text-dim">
                      topic: {g.topicId} • gen {g.generationId} • {g.state}
                    </div>
                    <div className="flex flex-wrap gap-1 pt-1">
                      {Object.entries(g.committedOffsets).map(([pId, off]) => (
                        <span key={pId} className="px-1.5 py-0.5 rounded bg-white/5 border border-white/10 text-accent-green">
                          P-{pId}:@{off}
                        </span>
                      ))}
                    </div>
                  </div>
                ))}
              </div>
            </div>
          </div>
        )}
      </div>
    </div>
  );
};
