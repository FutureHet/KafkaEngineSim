import { useState } from 'react';
import { SCENARIOS } from '../engine/KafkaSimulator';
import { Play, Sparkles, X } from 'lucide-react';
import { motion } from 'framer-motion';

interface ScenariosBarProps {
  onRunAction: (actionKey: string) => void;
  onClose: () => void;
}

export const ScenariosBar: React.FC<ScenariosBarProps> = ({ onRunAction, onClose }) => {
  const [selectedId, setSelectedId] = useState(SCENARIOS[0].id);
  const [completedSteps, setCompletedSteps] = useState<Set<string>>(new Set());

  const active = SCENARIOS.find(s => s.id === selectedId) ?? SCENARIOS[0];

  const handleStep = (actionKey: string) => {
    onRunAction(actionKey);
    setCompletedSteps(prev => {
      const next = new Set(prev);
      next.add(actionKey);
      return next;
    });
  };

  return (
    <motion.div
      initial={{ opacity: 0, height: 0 }}
      animate={{ opacity: 1, height: 'auto' }}
      exit={{ opacity: 0, height: 0 }}
      className="shrink-0 border-b border-accent-yellow/25 bg-[#0c0e14]/95 backdrop-blur-xl z-30 overflow-hidden"
    >
      <div className="px-4 lg:px-6 py-3 space-y-3">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex items-center gap-2 flex-wrap">
            <span className="flex items-center gap-1.5 text-[10px] font-bold uppercase tracking-widest text-accent-yellow mr-2">
              <Sparkles className="w-3.5 h-3.5" /> Interactive Labs
            </span>
            {SCENARIOS.map(sc => (
              <button
                key={sc.id}
                onClick={() => setSelectedId(sc.id)}
                className={`px-2.5 py-1 rounded-lg text-[10px] font-bold border transition-all ${
                  selectedId === sc.id
                    ? 'bg-accent-yellow/20 border-accent-yellow/40 text-accent-yellow'
                    : 'bg-white/[0.03] border-white/10 text-dim hover:text-white/80'
                }`}
              >
                {sc.title}
              </button>
            ))}
          </div>
          <button
            onClick={onClose}
            className="p-1 rounded hover:bg-white/10 text-dim hover:text-white"
            title="Close scenarios bar"
          >
            <X className="w-4 h-4" />
          </button>
        </div>

        <div className="grid grid-cols-1 md:grid-cols-2 xl:grid-cols-4 gap-2.5">
          {active.steps.map((step, idx) => {
            const done = completedSteps.has(step.actionKey);
            return (
              <div
                key={step.actionKey}
                className={`rounded-xl p-2.5 border flex flex-col justify-between gap-2 ${
                  done
                    ? 'bg-accent-green/5 border-accent-green/30'
                    : 'bg-black/40 border-white/10'
                }`}
              >
                <div>
                  <div className="text-[10px] font-bold text-white flex items-center gap-1.5">
                    <span className="font-mono text-accent-yellow">{idx + 1}.</span> {step.title}
                  </div>
                  <p className="text-[9.5px] text-dim mt-1 leading-snug">{step.explanation}</p>
                </div>
                <button
                  onClick={() => handleStep(step.actionKey)}
                  className="self-start flex items-center gap-1 px-2.5 py-1 rounded-lg bg-accent-yellow/15 hover:bg-accent-yellow/25 border border-accent-yellow/35 text-accent-yellow text-[9px] font-bold uppercase tracking-wider transition-all"
                >
                  <Play className="w-2.5 h-2.5 fill-current" /> {step.actionLabel}
                </button>
              </div>
            );
          })}
        </div>
      </div>
    </motion.div>
  );
};
