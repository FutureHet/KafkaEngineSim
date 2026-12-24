import { useEffect, useMemo, useState } from 'react';
import { simulator } from '../engine/KafkaSimulator';
import { getPartitionPreview } from '../engine/murmur2';
import { AcksMode, PartitionStrategy } from '../types';
import {
  AlertTriangle,
  Box,
  Play,
  Radio,
  ShieldCheck,
  Square,
  Terminal,
  Zap,
} from 'lucide-react';

interface ProducerViewProps {
  topicId: string;
  onSelectTopic: (topicId: string) => void;
  onMessageProduced: () => void;
}

const PRESETS = [
  { label: 'Order', key: 'user_42', payload: '{"event":"order_created","item":"laptop","usd":1299}' },
  { label: 'Payment', key: 'acct_99', payload: '{"event":"payment_settled","method":"card","usd":250}' },
  { label: 'Keyless', key: '', payload: '{"event":"pageview","path":"/checkout"}' },
  { label: 'Hot Key', key: 'vip_store', payload: '{"event":"flash_sale","sku":"TV-99"}' },
];

export const ProducerView: React.FC<ProducerViewProps> = ({
  topicId,
  onSelectTopic,
  onMessageProduced,
}) => {
  const [payload, setPayload] = useState(PRESETS[0].payload);
  const [key, setKey] = useState('user_42');
  const [batchSize, setBatchSize] = useState(1);
  const [isTombstone, setIsTombstone] = useState(false);
  const [autoStream, setAutoStream] = useState(false);
  const [streamRate, setStreamRate] = useState(2);
  const [lastFeedback, setLastFeedback] = useState<{ ok: boolean; text: string } | null>(null);

  const topic = simulator.topics.get(topicId);
  const allTopics = Array.from(simulator.topics.values());
  const partitionCount = topic?.partitions ?? 3;
  const { config } = simulator;

  const murmurPreview = useMemo(() => {
    if (!key) return null;
    return getPartitionPreview(key, partitionCount);
  }, [key, partitionCount]);

  useEffect(() => {
    if (!autoStream) return;
    const interval = setInterval(() => {
      const k = config.partitionStrategy === 'key-hash' ? key || null : null;
      const res = simulator.produce(topicId, k, payload, { count: 1, isTombstone });
      if (res.error) {
        setLastFeedback({ ok: false, text: res.error });
      }
      onMessageProduced();
    }, Math.max(150, Math.round(1000 / streamRate)));
    return () => clearInterval(interval);
  }, [autoStream, streamRate, topicId, key, payload, isTombstone, config.partitionStrategy, onMessageProduced]);

  const handleProduce = () => {
    const res = simulator.produce(topicId, key || null, payload, {
      count: batchSize,
      isTombstone,
    });
    if (res.error) {
      setLastFeedback({ ok: false, text: res.error });
    } else if (res.buffered > 0 && res.accepted === 0) {
      setLastFeedback({
        ok: true,
        text: `Buffered ${res.buffered} msg in accumulator (waiting for linger/batch).`,
      });
    } else {
      setLastFeedback({
        ok: true,
        text: `Sent ${res.accepted} → ${res.partitionIds.map(p => `P-${p}`).join(', ')} (acks=${config.acks})`,
      });
    }
    onMessageProduced();
    setTimeout(() => setLastFeedback(null), 3200);
  };

  const pendingBatches = Array.from(simulator.pendingBatches.entries()).filter(([, b]) => b.topicId === topicId);

  return (
    <div className="flex flex-col gap-3.5 text-xs">
      {/* Topic Selector */}
      <div>
        <label className="text-[9px] text-dim uppercase tracking-widest font-bold block mb-1">
          Target Topic
        </label>
        <select
          value={topicId}
          onChange={(e) => onSelectTopic(e.target.value)}
          className="w-full bg-black/50 border border-white/10 rounded-lg px-3 py-2 text-xs font-mono text-accent-blue focus:outline-none focus:border-accent-blue/50"
        >
          {allTopics.map(t => (
            <option key={t.id} value={t.id} className="bg-[#0d1117] text-white">
              {t.name} ({t.partitions}P, RF={t.replicationFactor}, {t.cleanupPolicy})
            </option>
          ))}
        </select>
      </div>

      {/* Quick Presets */}
      <div className="flex flex-wrap gap-1.5">
        {PRESETS.map(p => (
          <button
            key={p.label}
            onClick={() => {
              setKey(p.key);
              setPayload(p.payload);
              setIsTombstone(false);
            }}
            className="px-2 py-1 rounded-md text-[9px] font-bold uppercase tracking-wider bg-white/[0.04] hover:bg-accent-blue/15 border border-white/10 text-white/70 hover:text-accent-blue transition-all"
          >
            {p.label}
          </button>
        ))}
      </div>

      {/* Routing Strategy */}
      <div>
        <label className="text-[9px] text-dim uppercase tracking-widest font-bold block mb-1">
          Partitioner Strategy
        </label>
        <div className="grid grid-cols-2 gap-1.5">
          {(
            [
              { id: 'key-hash', label: 'Murmur2 Hash' },
              { id: 'sticky', label: 'Sticky (2.4+)' },
              { id: 'round-robin', label: 'Round-Robin' },
              { id: 'manual', label: 'Manual P-#' },
            ] as { id: PartitionStrategy; label: string }[]
          ).map(s => (
            <button
              key={s.id}
              onClick={() => {
                simulator.config.partitionStrategy = s.id;
                onMessageProduced();
              }}
              className={`px-2 py-1.5 rounded-lg text-[9px] font-bold uppercase tracking-wider border transition-all ${
                config.partitionStrategy === s.id
                  ? 'bg-accent-blue/15 border-accent-blue/40 text-accent-blue'
                  : 'bg-white/[0.02] border-white/5 text-dim hover:text-white/80'
              }`}
            >
              {s.label}
            </button>
          ))}
        </div>

        {config.partitionStrategy === 'manual' && (
          <div className="mt-2 flex items-center gap-2">
            <span className="text-[9px] text-dim uppercase font-bold">Partition:</span>
            <select
              value={Math.min(config.manualPartition, partitionCount - 1)}
              onChange={(e) => {
                simulator.config.manualPartition = Number(e.target.value);
                onMessageProduced();
              }}
              className="bg-black/50 border border-white/10 rounded px-2 py-1 text-[10px] font-mono text-white"
            >
              {Array.from({ length: partitionCount }).map((_, idx) => (
                <option key={idx} value={idx} className="bg-[#0d1117]">
                  P-{idx}
                </option>
              ))}
            </select>
          </div>
        )}
      </div>

      {/* Routing Key + Live Murmur2 Preview */}
      <div>
        <div className="flex items-center justify-between mb-1">
          <span className="flex items-center gap-1 text-[9px] text-dim uppercase tracking-widest font-bold">
            <Zap className="w-3 h-3 text-accent-blue" /> Routing Key
          </span>
          <label className="flex items-center gap-1 text-[9px] text-dim cursor-pointer">
            <input
              type="checkbox"
              checked={isTombstone}
              onChange={(e) => setIsTombstone(e.target.checked)}
              className="accent-accent-red"
            />
            Tombstone (null)
          </label>
        </div>
        <input
          type="text"
          className="w-full bg-black/50 border border-white/10 rounded-lg px-3 py-2 text-xs font-mono focus:outline-none focus:border-accent-blue/50 placeholder:text-white/20"
          placeholder="null (uses Sticky / RR)"
          value={key}
          onChange={(e) => setKey(e.target.value)}
        />
        {config.partitionStrategy === 'key-hash' && murmurPreview && (
          <div className="mt-1.5 px-2.5 py-1.5 rounded-lg bg-accent-blue/5 border border-accent-blue/20 text-[9px] font-mono text-white/75 flex items-center justify-between">
            <span>
              murmur2("{key}") & 0x7fffffff % {partitionCount}
            </span>
            <span className="text-accent-blue font-bold">→ P-{murmurPreview.partition}</span>
          </div>
        )}
      </div>

      {/* Payload */}
      <div>
        <div className="flex items-center gap-1 mb-1">
          <Terminal className="w-3 h-3 text-accent-blue" />
          <span className="text-[9px] text-dim uppercase tracking-widest font-bold">Event Payload</span>
        </div>
        <textarea
          disabled={isTombstone}
          className="w-full h-20 bg-black/50 border border-white/10 rounded-lg px-3 py-2 text-[11px] font-mono focus:outline-none focus:border-accent-blue/50 custom-scrollbar resize-none disabled:opacity-40"
          value={isTombstone ? '<null tombstone — marks key for compaction deletion>' : payload}
          onChange={(e) => setPayload(e.target.value)}
        />
      </div>

      {/* Durability Controls (acks, idempotence, linger) */}
      <div className="bg-white/[0.02] border border-white/5 rounded-xl p-2.5 space-y-2.5">
        <div className="flex items-center justify-between">
          <span className="flex items-center gap-1 text-[9px] font-bold uppercase tracking-widest text-dim">
            <ShieldCheck className="w-3 h-3 text-accent-green" /> acks
          </span>
          <div className="flex gap-1">
            {(['0', '1', 'all'] as AcksMode[]).map(mode => (
              <button
                key={mode}
                onClick={() => {
                  simulator.config.acks = mode;
                  onMessageProduced();
                }}
                className={`px-2 py-0.5 rounded text-[9px] font-mono font-bold border transition-all ${
                  config.acks === mode
                    ? mode === 'all'
                      ? 'bg-accent-green/20 border-accent-green/40 text-accent-green'
                      : mode === '1'
                        ? 'bg-accent-yellow/20 border-accent-yellow/40 text-accent-yellow'
                        : 'bg-accent-red/20 border-accent-red/40 text-accent-red'
                    : 'border-white/10 text-dim hover:text-white/70'
                }`}
              >
                {mode}
              </button>
            ))}
          </div>
        </div>

        <div className="flex items-center justify-between text-[9px]">
          <span className="text-dim uppercase tracking-widest font-bold">enable.idempotence</span>
          <button
            onClick={() => {
              simulator.config.enableIdempotence = !config.enableIdempotence;
              onMessageProduced();
            }}
            className={`px-2 py-0.5 rounded font-mono font-bold border ${
              config.enableIdempotence
                ? 'bg-accent-green/15 border-accent-green/30 text-accent-green'
                : 'bg-white/5 border-white/10 text-dim'
            }`}
          >
            {config.enableIdempotence ? 'ON (PID+Seq)' : 'OFF'}
          </button>
        </div>

        <div className="flex items-center justify-between text-[9px]">
          <span className="text-dim uppercase tracking-widest font-bold">linger (ticks)</span>
          <div className="flex items-center gap-2">
            <input
              type="range"
              min={0}
              max={6}
              value={config.lingerTicks}
              onChange={(e) => {
                simulator.config.lingerTicks = Number(e.target.value);
                onMessageProduced();
              }}
              className="w-16 accent-accent-blue"
            />
            <span className="font-mono text-white/80 w-4 text-right">{config.lingerTicks}</span>
          </div>
        </div>
      </div>

      {/* Pending Accumulator Batches */}
      {pendingBatches.length > 0 && (
        <div className="bg-accent-yellow/5 border border-accent-yellow/20 rounded-xl p-2 space-y-1.5">
          <div className="flex items-center gap-1.5 text-[9px] font-bold uppercase tracking-widest text-accent-yellow">
            <Box className="w-3 h-3" /> RecordAccumulator ({pendingBatches.length})
          </div>
          {pendingBatches.map(([bKey, batch]) => (
            <div key={bKey} className="flex items-center justify-between text-[9px] font-mono text-white/80">
              <span>P-{batch.partitionId}: {batch.messages.length}/{batch.maxBatchSize} msgs</span>
              <button
                onClick={() => {
                  simulator.flushBatch(bKey);
                  onMessageProduced();
                }}
                className="text-accent-yellow hover:underline"
              >
                Flush
              </button>
            </div>
          ))}
        </div>
      )}

      {/* Batch + Emit */}
      <div className="space-y-2 pt-2 border-t border-white/5">
        <div className="flex gap-1.5">
          {[1, 10, 50].map(size => (
            <button
              key={size}
              onClick={() => setBatchSize(size)}
              className={`flex-1 py-1.5 rounded-lg text-[10px] font-bold tracking-widest uppercase border transition-all ${
                batchSize === size
                  ? 'bg-accent-blue/15 border-accent-blue/40 text-accent-blue'
                  : 'bg-white/[0.02] border-white/5 text-dim hover:text-white/70'
              }`}
            >
              x{size}
            </button>
          ))}
        </div>

        <button
          onClick={handleProduce}
          className="w-full h-10 rounded-xl flex items-center justify-center gap-2 transition-all active:scale-[0.98] text-white font-bold text-xs uppercase tracking-wider vibrant-gradient-blue hover:shadow-[0_0_20px_rgba(0,210,255,0.3)]"
        >
          <Play className="w-3.5 h-3.5 fill-current" />
          Publish {batchSize > 1 ? `(${batchSize})` : 'Event'}
        </button>

        {/* Auto-stream */}
        <div className="flex items-center gap-2 bg-white/[0.02] border border-white/5 rounded-lg px-2.5 py-1.5">
          <button
            onClick={() => setAutoStream(v => !v)}
            className={`flex items-center gap-1 px-2 py-1 rounded text-[9px] font-bold uppercase tracking-wider border transition-all ${
              autoStream
                ? 'bg-accent-red/20 border-accent-red/40 text-accent-red'
                : 'bg-accent-blue/10 border-accent-blue/25 text-accent-blue'
            }`}
          >
            {autoStream ? <Square className="w-2.5 h-2.5 fill-current" /> : <Radio className="w-2.5 h-2.5" />}
            {autoStream ? 'Stop' : 'Stream'}
          </button>
          <input
            type="range"
            min={1}
            max={10}
            value={streamRate}
            onChange={(e) => setStreamRate(Number(e.target.value))}
            className="flex-1 accent-accent-blue"
          />
          <span className="text-[9px] font-mono text-dim">{streamRate}/s</span>
        </div>

        {lastFeedback && (
          <div
            className={`flex items-start gap-1.5 px-2.5 py-1.5 rounded-lg text-[10px] font-mono border ${
              lastFeedback.ok
                ? 'bg-accent-green/10 border-accent-green/25 text-accent-green'
                : 'bg-accent-red/10 border-accent-red/30 text-accent-red'
            }`}
          >
            {!lastFeedback.ok && <AlertTriangle className="w-3 h-3 shrink-0 mt-0.5" />}
            <span className="break-words">{lastFeedback.text}</span>
          </div>
        )}
      </div>
    </div>
  );
};
