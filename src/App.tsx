import { useCallback, useEffect, useRef, useState } from 'react';
import { AnimatePresence, motion } from 'framer-motion';
import { Database, Network, Plus, Waves } from 'lucide-react';
import { simulator } from './engine/KafkaSimulator';
import { AppMode, InternalsTab, MessageFlowEvent } from './types';
import { HeaderBar } from './components/HeaderBar';
import { ProducerView } from './components/ProducerView';
import { BrokerNodeComponent } from './components/BrokerNode';
import { ConsumerView } from './components/ConsumerView';
import { FlowOverlay } from './components/FlowOverlay';
import { PartitionInspectorModal } from './components/PartitionInspectorModal';
import { TopicManagerModal } from './components/TopicManagerModal';
import { InternalsView } from './components/InternalsView';
import { ScenariosBar } from './components/ScenariosBar';
import { NarrationFooter } from './components/NarrationFooter';

export default function App() {
  simulator.ensureBootstrapped();

  const [, setTick] = useState(0);
  const [mode, setMode] = useState<AppMode>('overview');
  const [internalsTab, setInternalsTab] = useState<InternalsTab>('kraft');
  const [scenariosOpen, setScenariosOpen] = useState(false);
  const [activeTopicId, setActiveTopicId] = useState<string>('order-stream');
  const [flowEvents, setFlowEvents] = useState<MessageFlowEvent[]>([]);
  const [flashTarget, setFlashTarget] = useState<{ brokerId: string; partitionId: number } | null>(null);
  const [inspectTarget, setInspectTarget] = useState<{ topicId: string; partitionId: number } | null>(null);
  const [showTopicModal, setShowTopicModal] = useState(false);
  const [simSpeed, setSimSpeed] = useState(simulator.config.simSpeed);
  const [paused, setPaused] = useState(simulator.config.paused);

  const flowContainerRef = useRef<HTMLDivElement>(null);
  const flashTimerRef = useRef<number | null>(null);

  const forceUpdate = useCallback(() => setTick(t => t + 1), []);

  // Ensure activeTopicId still exists after resets
  const resolvedTopicId = simulator.topics.has(activeTopicId)
    ? activeTopicId
    : Array.from(simulator.topics.keys())[0] ?? 'order-stream';

  // Flow event listener (produce, replicate, consume, elect, rebalance)
  useEffect(() => {
    const unsub = simulator.onFlow((event) => {
      if (event.type === 'produce' && event.targetBrokerId) {
        setFlashTarget({ brokerId: event.targetBrokerId, partitionId: event.partitionId });
        if (flashTimerRef.current) window.clearTimeout(flashTimerRef.current);
        flashTimerRef.current = window.setTimeout(() => setFlashTarget(null), 450);
      }

      if (event.type === 'produce' || event.type === 'replicate' || event.type === 'consume') {
        setFlowEvents(prev => [...prev.slice(-16), event]);
        window.setTimeout(() => {
          setFlowEvents(prev => prev.filter(e => e.id !== event.id));
        }, 720);
      }
    });
    return unsub;
  }, []);

  // Configurable engine clock
  useEffect(() => {
    const ms = Math.max(120, Math.round(500 / simSpeed));
    const timer = window.setInterval(() => {
      if (!paused) {
        simulator.step();
        setTick(t => t + 1);
      }
    }, ms);
    return () => window.clearInterval(timer);
  }, [simSpeed, paused]);

  const handleReset = () => {
    simulator.resetCluster(3, 'order-stream', 3, 2);
    simulator.config.paused = false;
    setPaused(false);
    setSimSpeed(simulator.config.simSpeed);
    setActiveTopicId('order-stream');
    setInspectTarget(null);
    setFlowEvents([]);
    forceUpdate();
  };

  const handleScenarioAction = (actionKey: string) => {
    const outcome = simulator.runScenarioAction(actionKey);
    setPaused(simulator.config.paused);
    setSimSpeed(simulator.config.simSpeed);
    if (outcome.focusTopic) setActiveTopicId(outcome.focusTopic);
    if (outcome.switchMode) setMode(outcome.switchMode);
    if (outcome.switchInternalsTab) setInternalsTab(outcome.switchInternalsTab);
    if (outcome.inspectPartition) setInspectTarget(outcome.inspectPartition);
    forceUpdate();
  };

  const onlineBrokers = simulator.getReachableBrokers();
  const topicPartitions = simulator.partitions.get(resolvedTopicId) ?? [];
  const topicGroups = simulator.getGroupsForTopic(resolvedTopicId);
  const totalMessages = simulator.getTotalMessages(resolvedTopicId);
  const totalLag = topicGroups.reduce((acc, g) => acc + simulator.getLag(resolvedTopicId, g.id), 0);
  const underReplicated = simulator.getUnderReplicatedCount();

  return (
    <div className="min-h-screen flex flex-col relative">
      <div className="mesh-bg opacity-50" />

      <HeaderBar
        mode={mode}
        onModeChange={setMode}
        scenariosOpen={scenariosOpen}
        onToggleScenarios={() => setScenariosOpen(v => !v)}
        onlineBrokers={onlineBrokers.length}
        totalBrokers={simulator.brokers.length}
        totalMessages={totalMessages}
        totalLag={totalLag}
        partitionCount={topicPartitions.length}
        underReplicated={underReplicated}
        paused={paused}
        simSpeed={simSpeed}
        onTogglePause={() => {
          const next = !paused;
          simulator.config.paused = next;
          setPaused(next);
          forceUpdate();
        }}
        onStep={() => {
          simulator.step(true);
          forceUpdate();
        }}
        onSpeedChange={(s) => {
          simulator.config.simSpeed = s;
          setSimSpeed(s);
          forceUpdate();
        }}
        onReset={handleReset}
      />

      <AnimatePresence>
        {scenariosOpen && (
          <ScenariosBar
            onRunAction={handleScenarioAction}
            onClose={() => setScenariosOpen(false)}
          />
        )}
      </AnimatePresence>

      {/* Main Content */}
      {mode === 'overview' ? (
        <main
          ref={flowContainerRef}
          className="flex-1 grid grid-cols-1 lg:grid-cols-[290px_minmax(0,1fr)_320px] gap-4 p-4 relative z-10 overflow-x-hidden"
        >
          {/* SVG live packet overlay */}
          <FlowOverlay containerRef={flowContainerRef} events={flowEvents} />

          {/* Left: Producer */}
          <motion.section
            data-panel="producer"
            initial={{ opacity: 0, x: -16 }}
            animate={{ opacity: 1, x: 0 }}
            className="flex flex-col glass-panel overflow-hidden lg:max-h-[calc(100vh-120px)]"
          >
            <div className="px-4 py-2.5 border-b border-white/10 flex items-center justify-between bg-accent-blue/5 shrink-0">
              <div className="flex items-center gap-2">
                <Network className="w-3.5 h-3.5 text-accent-blue" />
                <span className="text-[10px] font-bold uppercase tracking-widest text-white/85">Producer</span>
              </div>
              <span className="text-[8px] px-1.5 py-0.5 rounded bg-accent-blue/10 text-accent-blue border border-accent-blue/20 font-mono">
                acks={simulator.config.acks}
              </span>
            </div>
            <div className="flex-1 overflow-y-auto custom-scrollbar p-3.5">
              <ProducerView
                topicId={resolvedTopicId}
                onSelectTopic={(tId) => {
                  setActiveTopicId(tId);
                  forceUpdate();
                }}
                onMessageProduced={forceUpdate}
              />
            </div>
          </motion.section>

          {/* Center: Broker Cluster */}
          <motion.section
            initial={{ opacity: 0, y: 12 }}
            animate={{ opacity: 1, y: 0 }}
            transition={{ delay: 0.05 }}
            className="flex flex-col min-w-0 lg:max-h-[calc(100vh-120px)]"
          >
            <div className="flex flex-wrap items-center justify-between gap-2 px-4 py-2.5 bg-white/[0.03] rounded-t-2xl border border-white/10 border-b-0 shrink-0">
              <div className="flex items-center gap-2">
                <Database className="w-4 h-4 text-accent-purple" />
                <span className="text-[10px] font-bold uppercase tracking-widest text-white/85">Broker Cluster</span>
                <span className="text-[9px] text-dim font-mono">
                  {onlineBrokers.length}/{simulator.brokers.length} online • {resolvedTopicId}
                </span>
              </div>
              <div className="flex items-center gap-2">
                <button
                  onClick={() => setShowTopicModal(true)}
                  className="flex items-center gap-1 text-[9px] font-bold uppercase tracking-widest text-accent-blue bg-accent-blue/10 hover:bg-accent-blue/20 border border-accent-blue/25 px-2.5 py-1.5 rounded-lg transition-all"
                >
                  <Database className="w-3 h-3" /> Topics ({simulator.topics.size})
                </button>
                <button
                  onClick={() => {
                    simulator.addBroker();
                    forceUpdate();
                  }}
                  className="flex items-center gap-1 text-[9px] font-bold uppercase tracking-widest text-accent-purple bg-accent-purple/10 hover:bg-accent-purple/20 border border-accent-purple/25 px-2.5 py-1.5 rounded-lg transition-all"
                >
                  <Plus className="w-3 h-3" /> Broker
                </button>
              </div>
            </div>

            <div className="flex-1 overflow-y-auto custom-scrollbar bg-white/[0.015] border border-white/10 rounded-b-2xl p-3.5 space-y-3">
              {/* Legend */}
              <div className="flex flex-wrap items-center gap-3 text-[9px] font-mono text-dim px-1">
                <span className="flex items-center gap-1"><span className="text-accent-yellow">★</span> L-# = Leader</span>
                <span className="flex items-center gap-1"><span className="text-accent-purple">F-#</span> = Follower Replica</span>
                <span className="flex items-center gap-1"><span className="w-2 h-2 rounded-sm bg-accent-green inline-block" /> HW = Committed</span>
                <span className="ml-auto text-white/40">Click any partition to inspect log & segments</span>
              </div>

              <AnimatePresence>
                {simulator.brokers.map(broker => (
                  <BrokerNodeComponent
                    key={broker.id}
                    broker={broker}
                    replicas={simulator.getReplicasForBroker(broker.id, resolvedTopicId)}
                    groups={topicGroups}
                    canKill={onlineBrokers.length > 1}
                    onKill={() => {
                      simulator.killBroker(broker.id);
                      forceUpdate();
                    }}
                    onRestart={() => {
                      simulator.restartBroker(broker.id);
                      forceUpdate();
                    }}
                    flashPartitionId={flashTarget?.brokerId === broker.id ? flashTarget.partitionId : null}
                    onInspectPartition={(tId, pId) => setInspectTarget({ topicId: tId, partitionId: pId })}
                  />
                ))}
              </AnimatePresence>
            </div>
          </motion.section>

          {/* Right: Consumer Groups */}
          <motion.section
            initial={{ opacity: 0, x: 16 }}
            animate={{ opacity: 1, x: 0 }}
            transition={{ delay: 0.1 }}
            className="flex flex-col glass-panel overflow-hidden lg:max-h-[calc(100vh-120px)]"
          >
            <div className="px-4 py-2.5 border-b border-white/10 flex items-center justify-between bg-accent-green/5 shrink-0">
              <div className="flex items-center gap-2">
                <Waves className="w-3.5 h-3.5 text-accent-green" />
                <span className="text-[10px] font-bold uppercase tracking-widest text-white/85">Consumer Groups</span>
              </div>
              <span className="text-[8px] px-1.5 py-0.5 rounded bg-accent-green/10 text-accent-green border border-accent-green/20 font-mono">
                {topicGroups.length} group{topicGroups.length === 1 ? '' : 's'}
              </span>
            </div>
            <div className="flex-1 overflow-hidden">
              <ConsumerView topicId={resolvedTopicId} onUpdate={forceUpdate} />
            </div>
          </motion.section>
        </main>
      ) : (
        <InternalsView
          activeTab={internalsTab}
          onTabChange={setInternalsTab}
          topicId={resolvedTopicId}
          onInspectPartition={(tId, pId) => setInspectTarget({ topicId: tId, partitionId: pId })}
          onUpdate={forceUpdate}
        />
      )}

      <NarrationFooter />

      {/* Modals */}
      <AnimatePresence>
        {inspectTarget && (
          <PartitionInspectorModal
            topicId={inspectTarget.topicId}
            partitionId={inspectTarget.partitionId}
            onClose={() => setInspectTarget(null)}
            onUpdate={forceUpdate}
          />
        )}
        {showTopicModal && (
          <TopicManagerModal
            onClose={() => setShowTopicModal(false)}
            onSelectTopic={(tId) => {
              setActiveTopicId(tId);
              forceUpdate();
            }}
            onUpdate={forceUpdate}
          />
        )}
      </AnimatePresence>
    </div>
  );
}
