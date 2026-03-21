import { useState, useEffect, useCallback } from 'react';
import { simulator } from './engine/KafkaSimulator';
import { ProducerView } from './components/ProducerView';
import { BrokerNodeComponent } from './components/BrokerNode';
import { ConsumerView } from './components/ConsumerView';
import { MessageFlowEvent } from './types';
import { Database, Network, Waves, Zap, Activity, Plus, ArrowRight } from 'lucide-react';
import { motion, AnimatePresence } from 'framer-motion';

const TOPIC_ID = 'order-stream';
const GROUP_ID = 'analytics-group';

export default function App() {
  const [tick, setTick] = useState(0);
  const [topicInitialized, setTopicInitialized] = useState(false);
  const [flowEvents, setFlowEvents] = useState<MessageFlowEvent[]>([]);
  const [flashPartition, setFlashPartition] = useState<{ brokerId: string; partitionId: number } | null>(null);

  // Bootstrap cluster
  useEffect(() => {
    if (!topicInitialized) {
      simulator.createTopic(TOPIC_ID, 3);
      simulator.addConsumer(GROUP_ID, 'consumer-0', TOPIC_ID);
      setTopicInitialized(true);
    }
  }, [topicInitialized]);

  // Listen for flow events (message animations)
  useEffect(() => {
    const unsub = simulator.onFlow((event) => {
      setFlowEvents(prev => [...prev, event]);
      if (event.type === 'produce') {
        setFlashPartition({ brokerId: event.brokerId, partitionId: event.partitionId });
        setTimeout(() => setFlashPartition(null), 800);
      }
      // Auto-remove after animation completes
      setTimeout(() => {
        setFlowEvents(prev => prev.filter(e => e.id !== event.id));
      }, 1500);
    });
    return unsub;
  }, []);

  // Consumer heartbeat
  useEffect(() => {
    const interval = setInterval(() => {
      simulator.consumerGroups.forEach(group => {
        group.members.forEach(member => {
          member.assignedPartitions.forEach(pId => {
            const topicPartitions = simulator.partitions.get(group.topicId);
            const partition = topicPartitions?.[pId];
            if (partition && member.currentOffset < partition.logEndOffset) {
              member.currentOffset += 1;
            }
          });
        });
      });
      setTick(t => t + 1);
    }, 200);
    return () => clearInterval(interval);
  }, []);

  const forceUpdate = useCallback(() => setTick(t => t + 1), []);

  if (!topicInitialized) return null;

  const topicPartitions = simulator.partitions.get(TOPIC_ID) || [];
  const group = simulator.consumerGroups.get(GROUP_ID);
  const totalLag = simulator.getLag(TOPIC_ID, GROUP_ID);
  const totalMessages = topicPartitions.reduce((acc, p) => acc + p.logEndOffset, 0);

  // Build consumer offset map for broker nodes
  const consumerOffsets = new Map<number, { offset: number; consumerId: string }>();
  group?.members.forEach(member => {
    member.assignedPartitions.forEach(pId => {
      consumerOffsets.set(pId, { offset: member.currentOffset, consumerId: member.id });
    });
  });

  const onlineBrokers = simulator.getOnlineBrokers();
  const produceFlowActive = flowEvents.some(e => e.type === 'produce');

  return (
    <div className="relative h-screen flex flex-col">
      <div className="mesh-bg opacity-40" />

      {/* Header */}
      <header className="h-14 shrink-0 flex items-center justify-between px-6 border-b border-white/5 bg-black/40 backdrop-blur-xl z-50">
        <div className="flex items-center gap-4">
          <div className="w-8 h-8 vibrant-gradient-blue rounded-lg flex items-center justify-center neon-border-blue">
            <Zap className="w-4 h-4 text-white" />
          </div>
          <div>
            <h1 className="text-sm font-bold tracking-tight text-white/90">
              Kafka Engine <span className="text-accent-blue font-mono font-normal text-xs">v1.2</span>
            </h1>
            <span className="flex items-center gap-1 text-[9px] text-accent-green font-bold uppercase tracking-widest">
              <Activity className="w-2.5 h-2.5 animate-pulse" /> {onlineBrokers.length} Brokers Online
            </span>
          </div>
        </div>

        <div className="flex gap-6 items-center text-right">
          <div>
            <div className="text-[9px] text-dim uppercase tracking-widest font-bold">Messages</div>
            <div className="text-sm font-mono text-accent-blue neon-text-blue">{totalMessages}</div>
          </div>
          <div className="w-px h-6 bg-white/10" />
          <div>
            <div className="text-[9px] text-dim uppercase tracking-widest font-bold">Lag</div>
            <div className={`text-sm font-mono ${totalLag > 5 ? 'text-accent-red neon-text-red animate-pulse' : 'text-accent-green neon-text-green'}`}>
              {totalLag}
            </div>
          </div>
          <div className="w-px h-6 bg-white/10" />
          <div>
            <div className="text-[9px] text-dim uppercase tracking-widest font-bold">Partitions</div>
            <div className="text-sm font-mono text-accent-purple">{topicPartitions.length}</div>
          </div>
        </div>
      </header>

      {/* Main Layout: Producer → Brokers → Consumers */}
      <main className="flex-1 flex items-stretch gap-0 overflow-hidden relative z-10">

        {/* Left: Producer */}
        <motion.div
          initial={{ opacity: 0, x: -20 }}
          animate={{ opacity: 1, x: 0 }}
          className="w-[300px] shrink-0 flex flex-col glass-panel m-4 mr-0 overflow-hidden"
        >
          <div className="px-4 py-3 border-b border-white/5 flex items-center justify-between bg-accent-blue/5">
            <div className="flex items-center gap-2">
              <Network className="w-3.5 h-3.5 text-accent-blue" />
              <span className="text-[10px] font-bold uppercase tracking-widest text-white/70">Producer</span>
            </div>
            <span className="text-[8px] px-1.5 py-0.5 rounded bg-accent-blue/10 text-accent-blue border border-accent-blue/20 font-mono">
              {TOPIC_ID}
            </span>
          </div>
          <div className="flex-1 overflow-y-auto custom-scrollbar p-4">
            <ProducerView topicId={TOPIC_ID} onMessageProduced={forceUpdate} />
          </div>
        </motion.div>

        {/* Flow Arrow: Producer → Broker */}
        <div className="flex items-center px-2 shrink-0">
          <motion.div
            animate={produceFlowActive ? {
              color: ['#00d2ff', '#00ffaa', '#00d2ff'],
              scale: [1, 1.3, 1],
            } : {}}
            transition={{ duration: 0.6 }}
            className="text-white/10"
          >
            <ArrowRight className="w-5 h-5" />
          </motion.div>
        </div>

        {/* Center: Broker Cluster */}
        <motion.section
          initial={{ opacity: 0, y: 20 }}
          animate={{ opacity: 1, y: 0 }}
          transition={{ delay: 0.1 }}
          className="flex-1 flex flex-col my-4 overflow-hidden"
        >
          {/* Cluster header */}
          <div className="flex items-center justify-between px-4 py-2.5 bg-white/[0.02] rounded-t-xl border border-white/5 border-b-0">
            <div className="flex items-center gap-2">
              <Database className="w-4 h-4 text-accent-purple" />
              <span className="text-[10px] font-bold uppercase tracking-widest text-white/70">Broker Cluster</span>
              <span className="text-[9px] text-dim font-mono ml-2">{simulator.brokers.length} total / {onlineBrokers.length} online</span>
            </div>
            <button
              onClick={() => { simulator.addBroker(); forceUpdate(); }}
              className="flex items-center gap-1.5 text-[9px] font-bold uppercase tracking-widest text-accent-purple bg-accent-purple/10 hover:bg-accent-purple/20 border border-accent-purple/20 px-3 py-1.5 rounded-lg transition-all"
            >
              <Plus className="w-3 h-3" /> Add Broker
            </button>
          </div>

          {/* Broker grid */}
          <div className="flex-1 overflow-y-auto custom-scrollbar bg-white/[0.01] border border-white/5 rounded-b-xl p-4">
            <div className="grid grid-cols-1 gap-4 auto-rows-min">
              <AnimatePresence>
                {simulator.brokers.map(broker => (
                  <BrokerNodeComponent
                    key={broker.id}
                    broker={broker}
                    partitions={simulator.getPartitionsForBroker(broker.id)}
                    consumerOffsets={consumerOffsets}
                    onRemove={() => { simulator.removeBroker(broker.id); forceUpdate(); }}
                    flashPartitionId={flashPartition?.brokerId === broker.id ? flashPartition.partitionId : null}
                  />
                ))}
              </AnimatePresence>
            </div>
          </div>
        </motion.section>

        {/* Flow Arrow: Broker → Consumer */}
        <div className="flex items-center px-2 shrink-0">
          <div className="text-white/10">
            <ArrowRight className="w-5 h-5" />
          </div>
        </div>

        {/* Right: Consumer Group */}
        <motion.div
          initial={{ opacity: 0, x: 20 }}
          animate={{ opacity: 1, x: 0 }}
          transition={{ delay: 0.2 }}
          className="w-[320px] shrink-0 flex flex-col glass-panel m-4 ml-0 overflow-hidden"
        >
          <div className="px-4 py-3 border-b border-white/5 flex items-center justify-between bg-accent-green/5">
            <div className="flex items-center gap-2">
              <Waves className="w-3.5 h-3.5 text-accent-green" />
              <span className="text-[10px] font-bold uppercase tracking-widest text-white/70">Consumers</span>
            </div>
            <span className="text-[8px] px-1.5 py-0.5 rounded bg-accent-green/10 text-accent-green border border-accent-green/20 font-mono">
              {GROUP_ID}
            </span>
          </div>
          <div className="flex-1 overflow-y-auto custom-scrollbar">
            <ConsumerView groupId={GROUP_ID} topicId={TOPIC_ID} onConsume={forceUpdate} />
          </div>
        </motion.div>
      </main>

      {/* Footer */}
      <footer className="h-7 shrink-0 bg-black/60 flex items-center justify-between px-6 text-[8px] text-dim font-bold uppercase tracking-widest z-50 border-t border-white/5">
        <div className="flex gap-6">
          <span className="flex items-center gap-1.5">
            <div className="w-1.5 h-1.5 rounded-full bg-accent-green" /> Cluster: Nominal
          </span>
          <span className="flex items-center gap-1.5">
            <div className="w-1.5 h-1.5 rounded-full bg-accent-purple" /> Replication: ISR Synced
          </span>
          <span className="flex items-center gap-1.5">
            <div className="w-1.5 h-1.5 rounded-full bg-accent-blue" /> Strategy: Hash Partitioning
          </span>
        </div>
        <span className="text-white/20">Kafka Engine Simulator</span>
      </footer>
    </div>
  );
}
