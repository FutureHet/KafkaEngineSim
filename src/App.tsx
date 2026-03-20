import React, { useState, useEffect, useCallback } from 'react';
import { simulator } from './engine/KafkaSimulator';
import { ProducerView } from './components/ProducerView';
import { PartitionLog } from './components/PartitionLog';
import { ConsumerView } from './components/ConsumerView';
import { Activity, Database, Cpu, Layout, Layers } from 'lucide-react';

const TOPIC_ID = 'order-stream';
const GROUP_ID = 'analytics-group';

export default function App() {
  const [tick, setTick] = useState(0);
  const [topicInitialized, setTopicInitialized] = useState(false);

  // Bootstrap local cluster
  useEffect(() => {
    if (!topicInitialized) {
      simulator.createTopic(TOPIC_ID, 3);
      simulator.addConsumer(GROUP_ID, 'consumer-0', TOPIC_ID);
      setTopicInitialized(true);
    }
  }, [topicInitialized]);

  // The Global Consumer Heartbeat
  useEffect(() => {
    const interval = setInterval(() => {
      let processed = false;

      simulator.consumerGroups.forEach(group => {
        group.members.forEach(member => {
          member.assignedPartitions.forEach(pId => {
            const partition = simulator.partitions.get(group.topicId)?.[pId];
            if (partition && member.currentOffset < partition.logEndOffset) {
              member.currentOffset += 1;
              processed = true;
            }
          });
        });
      });

      if (processed) setTick(t => t + 1);
    }, 150); // Simulation sweep rate

    return () => clearInterval(interval);
  }, []);

  const forceUpdate = useCallback(() => setTick(t => t + 1), []);

  if (!topicInitialized) return null;

  const topicPartitions = simulator.partitions.get(TOPIC_ID) || [];
  const group = simulator.consumerGroups.get(GROUP_ID);
  const totalLag = simulator.getLag(TOPIC_ID, GROUP_ID);

  return (
    <div className="kafka-dashboard flex flex-col h-screen overflow-hidden bg-[#080a0c] text-[#e8eaed]">
      {/* Top Navigation / Status Header */}
      <header className="h-16 flex items-center justify-between px-8 border-b border-white/5 bg-black/20 backdrop-blur-md">
        <div className="flex items-center gap-4">
          <div className="bg-accent-blue p-2 rounded-lg shadow-lg shadow-blue-900/40">
            <Activity className="w-5 h-5 text-white" />
          </div>
          <div className="flex flex-col">
            <h1 className="text-lg font-bold tracking-tight">Kafka Architecture Simulator</h1>
            <span className="text-[10px] text-dim uppercase tracking-widest font-bold">Cluster Status: <span className="text-accent-green">Active</span></span>
          </div>
        </div>

        <div className="flex gap-6 items-center">
          <div className="flex flex-col items-end">
            <span className="text-[10px] text-dim uppercase tracking-widest font-bold">Global Throughput</span>
            <span className="text-sm font-mono text-accent-green">{(tick * 1.2).toFixed(1)} events/s</span>
          </div>
          <div className="w-px h-8 bg-white/5" />
          <div className="flex flex-col items-end">
            <span className="text-[10px] text-dim uppercase tracking-widest font-bold text-red-500">Uncommitted Lag</span>
            <span className={`text-sm font-mono ${totalLag > 10 ? 'text-red-500 animate-pulse' : 'text-accent-yellow'}`}>{totalLag} pts</span>
          </div>
        </div>
      </header>

      <main className="flex-1 grid grid-cols-[320px_1fr_360px] gap-6 p-6 overflow-hidden">
        {/* Left Panel: Inbound Producer */}
        <aside className="producer-panel h-full overflow-y-auto pr-2 custom-scrollbar">
          <ProducerView topicId={TOPIC_ID} onMessageProduced={forceUpdate} />
        </aside>

        {/* Center Panel: Broker/Log Visualization */}
        <section className="canvas-area flex flex-col gap-4 h-full">
          <div className="flex items-center justify-between px-4 py-2 border border-white/5 rounded-lg bg-white/2 shadow-inner">
            <div className="flex items-center gap-2 text-dim">
              <Database className="w-4 h-4" />
              <span className="text-xs font-bold uppercase tracking-widest">Broker Cluster</span>
            </div>
            <div className="flex gap-2">
              <span className="flex items-center gap-1.5 px-2 py-0.5 rounded-full bg-blue-500/10 border border-blue-500/20 text-[10px] font-bold text-accent-blue uppercase">
                <Cpu className="w-3 h-3" />
                Controller: Broker-0
              </span>
            </div>
          </div>

          <div className="flex-1 overflow-y-auto no-scrollbar scroll-smooth">
            <div className="grid grid-cols-1 gap-2">
              {topicPartitions.map((p) => {
                const member = group?.members.find(m => m.assignedPartitions.includes(p.id));
                return (
                  <PartitionLog
                    key={p.id}
                    partition={p}
                    consumerOffset={member?.currentOffset || 0}
                  />
                );
              })}
            </div>
          </div>
        </section>

        {/* Right Panel: Consumer Operations */}
        <aside className="consumer-panel h-full">
          <ConsumerView groupId={GROUP_ID} topicId={TOPIC_ID} onConsume={forceUpdate} />
        </aside>
      </main>

      {/* Bottom Status Bar */}
      <footer className="h-10 px-6 border-t border-white/5 bg-black/40 flex items-center justify-between text-[10px] text-dim font-bold uppercase tracking-widest">
        <div className="flex gap-6">
          <span className="flex items-center gap-1.5"><Layout className="w-3 h-3" /> Topology: 1 Topic / 3 Partitions / 3 Brokers</span>
          <span className="flex items-center gap-1.5"><Layers className="w-3 h-3" /> Strategy: Hash-Based Partitioning</span>
        </div>
        <span>Engine Ver: 1.0.4-Sim-Alpha</span>
      </footer>
    </div>
  );
}
