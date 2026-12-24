import { AppMode } from '../types';
import {
  Activity,
  Cpu,
  Layers,
  Pause,
  Play,
  RotateCcw,
  SkipForward,
  Sparkles,
  Zap,
} from 'lucide-react';

interface HeaderBarProps {
  mode: AppMode;
  onModeChange: (mode: AppMode) => void;
  scenariosOpen: boolean;
  onToggleScenarios: () => void;
  onlineBrokers: number;
  totalBrokers: number;
  totalMessages: number;
  totalLag: number;
  partitionCount: number;
  underReplicated: number;
  paused: boolean;
  simSpeed: number;
  onTogglePause: () => void;
  onStep: () => void;
  onSpeedChange: (speed: number) => void;
  onReset: () => void;
}

const SPEEDS = [0.25, 0.5, 1, 2, 4];

export const HeaderBar: React.FC<HeaderBarProps> = ({
  mode,
  onModeChange,
  scenariosOpen,
  onToggleScenarios,
  onlineBrokers,
  totalBrokers,
  totalMessages,
  totalLag,
  partitionCount,
  underReplicated,
  paused,
  simSpeed,
  onTogglePause,
  onStep,
  onSpeedChange,
  onReset,
}) => {
  return (
    <header className="shrink-0 min-h-14 px-4 lg:px-6 py-2 flex flex-wrap items-center justify-between gap-3 border-b border-white/10 bg-black/60 backdrop-blur-xl z-40">
      {/* Brand */}
      <div className="flex items-center gap-3">
        <div className="w-8 h-8 vibrant-gradient-blue rounded-lg flex items-center justify-center neon-border-blue shrink-0">
          <Zap className="w-4 h-4 text-white" />
        </div>
        <div>
          <h1 className="text-sm font-bold tracking-tight text-white/95 leading-tight">
            Kafka Engine{' '}
            <span
              className="text-accent-blue font-mono font-normal text-xs"
              title={`Build ref: ${__BUILD_REF__} • Built: ${__BUILD_TIME__}`}
            >
              v{__APP_VERSION__}
            </span>
          </h1>
          <div className="flex items-center gap-2 text-[9px] font-bold uppercase tracking-widest">
            <span className={`flex items-center gap-1 ${onlineBrokers < totalBrokers ? 'text-accent-yellow' : 'text-accent-green'}`}>
              <Activity className="w-2.5 h-2.5" /> {onlineBrokers}/{totalBrokers} Brokers
            </span>
            {underReplicated > 0 && (
              <span className="text-accent-red">• {underReplicated} Under-Rep</span>
            )}
          </div>
        </div>
      </div>

      {/* Mode Switcher */}
      <div className="flex items-center gap-1 bg-white/[0.04] p-1 rounded-xl border border-white/10">
        <button
          onClick={() => onModeChange('overview')}
          className={`flex items-center gap-1.5 px-3 py-1.5 rounded-lg text-[10px] font-bold uppercase tracking-wider transition-all ${
            mode === 'overview'
              ? 'bg-accent-blue/20 text-accent-blue border border-accent-blue/30'
              : 'text-dim hover:text-white/80'
          }`}
        >
          <Layers className="w-3 h-3" /> Overview
        </button>
        <button
          onClick={() => onModeChange('internals')}
          className={`flex items-center gap-1.5 px-3 py-1.5 rounded-lg text-[10px] font-bold uppercase tracking-wider transition-all ${
            mode === 'internals'
              ? 'bg-accent-purple/20 text-accent-purple border border-accent-purple/30'
              : 'text-dim hover:text-white/80'
          }`}
        >
          <Cpu className="w-3 h-3" /> Internals X-Ray
        </button>
        <button
          onClick={onToggleScenarios}
          className={`flex items-center gap-1.5 px-3 py-1.5 rounded-lg text-[10px] font-bold uppercase tracking-wider transition-all ${
            scenariosOpen
              ? 'bg-accent-yellow/20 text-accent-yellow border border-accent-yellow/30'
              : 'text-dim hover:text-white/80'
          }`}
        >
          <Sparkles className="w-3 h-3" /> Scenarios
        </button>
      </div>

      {/* Clock + KPIs */}
      <div className="flex items-center gap-4">
        <div className="flex items-center gap-1 bg-black/50 border border-white/10 rounded-lg p-1">
          <button
            onClick={onTogglePause}
            className={`p-1.5 rounded transition-all ${
              paused
                ? 'bg-accent-yellow/20 text-accent-yellow'
                : 'hover:bg-white/10 text-accent-green'
            }`}
            title={paused ? 'Resume engine clock' : 'Pause engine clock'}
          >
            {paused ? <Play className="w-3 h-3 fill-current" /> : <Pause className="w-3 h-3" />}
          </button>
          <button
            onClick={onStep}
            className="p-1.5 rounded hover:bg-white/10 text-white/70 hover:text-white transition-all"
            title="Step 1 simulation tick"
          >
            <SkipForward className="w-3 h-3" />
          </button>
          <div className="w-px h-4 bg-white/10 mx-0.5" />
          <select
            value={simSpeed}
            onChange={(e) => onSpeedChange(Number(e.target.value))}
            className="bg-transparent text-[10px] font-mono text-white/80 focus:outline-none px-1 cursor-pointer"
            title="Simulation speed"
          >
            {SPEEDS.map(s => (
              <option key={s} value={s} className="bg-[#0d1117] text-white">
                {s}x
              </option>
            ))}
          </select>
          <div className="w-px h-4 bg-white/10 mx-0.5" />
          <button
            onClick={onReset}
            className="p-1.5 rounded hover:bg-accent-red/15 text-dim hover:text-accent-red transition-all"
            title="Reset cluster"
          >
            <RotateCcw className="w-3 h-3" />
          </button>
        </div>

        <div className="hidden sm:flex gap-4 items-center text-right">
          <div>
            <div className="text-[8px] text-dim uppercase tracking-widest font-bold">Messages</div>
            <div className="text-sm font-mono font-semibold text-accent-blue neon-text-blue">{totalMessages}</div>
          </div>
          <div className="w-px h-6 bg-white/10" />
          <div>
            <div className="text-[8px] text-dim uppercase tracking-widest font-bold">Lag</div>
            <div
              className={`text-sm font-mono font-semibold ${
                totalLag > 5 ? 'text-accent-red neon-text-red' : totalLag > 0 ? 'text-accent-yellow' : 'text-accent-green neon-text-green'
              }`}
            >
              {totalLag}
            </div>
          </div>
          <div className="w-px h-6 bg-white/10" />
          <div>
            <div className="text-[8px] text-dim uppercase tracking-widest font-bold">Partitions</div>
            <div className="text-sm font-mono font-semibold text-accent-purple">{partitionCount}</div>
          </div>
        </div>
      </div>
    </header>
  );
};
