import { useState } from 'react';
import { simulator } from '../engine/KafkaSimulator';
import { ChevronDown, ChevronUp, Terminal } from 'lucide-react';

interface SparklineProps {
  values: number[];
  color: string;
}

const Sparkline: React.FC<SparklineProps> = ({ values, color }) => {
  if (values.length < 2) return <div className="w-16 h-4 bg-white/[0.03] rounded" />;
  const max = Math.max(1, ...values);
  const w = 64;
  const h = 16;
  const pts = values
    .map((v, i) => {
      const x = (i / (values.length - 1)) * w;
      const y = h - (v / max) * (h - 2) - 1;
      return `${x},${y}`;
    })
    .join(' ');
  return (
    <svg width={w} height={h} className="overflow-visible">
      <polyline fill="none" stroke={color} strokeWidth="1.5" points={pts} strokeLinejoin="round" />
    </svg>
  );
};

export const NarrationFooter: React.FC = () => {
  const [expanded, setExpanded] = useState(false);

  const offlineCount = simulator.getOfflinePartitionCount();
  const underRepCount = simulator.getUnderReplicatedCount();
  const onlineBrokers = simulator.getReachableBrokers().length;
  const totalBrokers = simulator.brokers.length;
  const latest = simulator.narrationLog[0];

  const clusterStatus =
    offlineCount > 0
      ? { label: `Offline (${offlineCount}P)`, color: 'bg-accent-red', text: 'text-accent-red' }
      : underRepCount > 0 || onlineBrokers < totalBrokers
        ? { label: `Degraded (${underRepCount}P)`, color: 'bg-accent-yellow', text: 'text-accent-yellow' }
        : { label: 'Nominal', color: 'bg-accent-green', text: 'text-accent-green' };

  const catColor: Record<string, string> = {
    produce: 'text-accent-blue',
    replicate: 'text-accent-purple',
    consume: 'text-accent-green',
    broker: 'text-accent-yellow',
    rebalance: 'text-accent-yellow',
    kraft: 'text-accent-purple',
    storage: 'text-accent-blue',
    error: 'text-accent-red',
  };

  const produceSeries = simulator.metricsHistory.map(m => m.produced);
  const lagSeries = simulator.metricsHistory.map(m => m.lag);

  return (
    <div className="shrink-0 bg-black/75 border-t border-white/10 backdrop-blur-xl z-40">
      {/* Expandable narration log */}
      {expanded && (
        <div className="max-h-48 overflow-y-auto px-4 lg:px-6 py-2.5 border-b border-white/10 custom-scrollbar space-y-1.5 bg-[#07090d]/95">
          {simulator.narrationLog.map(entry => (
            <div key={entry.id} className="flex items-start gap-2.5 text-[10px] font-mono">
              <span className="text-dim shrink-0">
                {new Date(entry.timestamp).toLocaleTimeString([], { hour12: false, hour: '2-digit', minute: '2-digit', second: '2-digit' })}
              </span>
              <span className={`uppercase font-bold w-16 shrink-0 ${catColor[entry.category] ?? 'text-dim'}`}>
                {entry.category}
              </span>
              <span className="text-white/90 font-semibold shrink-0">{entry.title}:</span>
              <span className="text-dim break-words">{entry.detail}</span>
            </div>
          ))}
        </div>
      )}

      {/* Compact bar */}
      <div className="h-8 px-4 lg:px-6 flex items-center justify-between gap-4 text-[9px] font-mono">
        <div className="flex items-center gap-4 min-w-0">
          <span className={`flex items-center gap-1.5 font-bold uppercase tracking-wider shrink-0 ${clusterStatus.text}`}>
            <span className={`w-1.5 h-1.5 rounded-full ${clusterStatus.color}`} />
            Cluster: {clusterStatus.label}
          </span>
          <span className="hidden md:inline text-dim shrink-0">
            KRaft Term: <strong className="text-accent-purple">{simulator.kraftTerm}</strong>
          </span>
          <span className="hidden md:inline text-dim shrink-0">
            Strategy: <strong className="text-accent-blue">{simulator.config.partitionStrategy}</strong>
          </span>
          <span className="hidden lg:inline text-dim shrink-0">
            acks: <strong className="text-accent-green">{simulator.config.acks}</strong>
          </span>

          {latest && (
            <button
              onClick={() => setExpanded(v => !v)}
              className="hidden sm:flex items-center gap-1.5 text-white/60 hover:text-white truncate max-w-[380px] transition-colors"
              title="Toggle full event narration log"
            >
              <Terminal className="w-3 h-3 shrink-0 text-accent-blue" />
              <span className="truncate">{latest.title} — {latest.detail}</span>
            </button>
          )}
        </div>

        <div className="flex items-center gap-4 shrink-0">
          <div className="hidden xl:flex items-center gap-1.5 text-dim">
            <span>Prod</span>
            <Sparkline values={produceSeries} color="#00d2ff" />
          </div>
          <div className="hidden xl:flex items-center gap-1.5 text-dim">
            <span>Lag</span>
            <Sparkline values={lagSeries} color="#ff9f43" />
          </div>
          <span className="hidden xl:inline text-white/30" title={`Built ${__BUILD_TIME__}`}>
            v{__APP_VERSION__} ({__BUILD_REF__})
          </span>
          <button
            onClick={() => setExpanded(v => !v)}
            className="flex items-center gap-1 px-2 py-0.5 rounded bg-white/5 hover:bg-white/10 border border-white/10 text-white/80 font-bold uppercase"
          >
            Log ({simulator.narrationLog.length})
            {expanded ? <ChevronDown className="w-3 h-3" /> : <ChevronUp className="w-3 h-3" />}
          </button>
        </div>
      </div>
    </div>
  );
};
