import { useEffect, useState } from 'react';
import { MessageFlowEvent } from '../types';

interface FlowOverlayProps {
  containerRef: React.RefObject<HTMLDivElement>;
  events: MessageFlowEvent[];
}

interface PacketCoord {
  id: string;
  x1: number;
  y1: number;
  x2: number;
  y2: number;
  color: string;
  label?: string;
}

export const FlowOverlay: React.FC<FlowOverlayProps> = ({ containerRef, events }) => {
  const [packets, setPackets] = useState<PacketCoord[]>([]);

  useEffect(() => {
    const root = containerRef.current;
    if (!root || events.length === 0) {
      setPackets([]);
      return;
    }

    const rootRect = root.getBoundingClientRect();
    const centerOf = (el: Element | null, side: 'left' | 'right' | 'center' = 'center') => {
      if (!el) return null;
      const r = el.getBoundingClientRect();
      const x =
        side === 'left'
          ? r.left - rootRect.left
          : side === 'right'
            ? r.right - rootRect.left
            : r.left - rootRect.left + r.width / 2;
      const y = r.top - rootRect.top + r.height / 2;
      return { x, y };
    };

    const next: PacketCoord[] = [];
    const recent = events.slice(-14);

    for (const ev of recent) {
      if (ev.type === 'produce' && ev.targetBrokerId) {
        const from = centerOf(root.querySelector('[data-panel="producer"]'), 'right');
        const to = centerOf(root.querySelector(`[data-broker-id="${ev.targetBrokerId}"]`), 'left');
        if (from && to) {
          next.push({ id: ev.id, x1: from.x, y1: from.y, x2: to.x, y2: to.y, color: '#00d2ff', label: ev.label });
        }
      } else if (ev.type === 'replicate' && ev.sourceBrokerId && ev.targetBrokerId) {
        const from = centerOf(root.querySelector(`[data-broker-id="${ev.sourceBrokerId}"]`), 'center');
        const to = centerOf(root.querySelector(`[data-broker-id="${ev.targetBrokerId}"]`), 'center');
        if (from && to) {
          next.push({ id: ev.id, x1: from.x + 16, y1: from.y, x2: to.x + 16, y2: to.y, color: '#bc62ff' });
        }
      } else if (ev.type === 'consume' && ev.sourceBrokerId && ev.consumerId) {
        const from = centerOf(root.querySelector(`[data-broker-id="${ev.sourceBrokerId}"]`), 'right');
        const to = centerOf(root.querySelector(`[data-consumer-id="${ev.consumerId}"]`), 'left');
        if (from && to) {
          next.push({ id: ev.id, x1: from.x, y1: from.y, x2: to.x, y2: to.y, color: '#00ffaa' });
        }
      }
    }
    setPackets(next);
  }, [containerRef, events]);

  if (packets.length === 0) return null;

  return (
    <svg className="pointer-events-none absolute inset-0 w-full h-full z-30 overflow-visible">
      <defs>
        <filter id="glow-packet" x="-50%" y="-50%" width="200%" height="200%">
          <feGaussianBlur stdDeviation="2.5" result="blur" />
          <feMerge>
            <feMergeNode in="blur" />
            <feMergeNode in="SourceGraphic" />
          </feMerge>
        </filter>
      </defs>
      {packets.map(p => {
        const midX = (p.x1 + p.x2) / 2;
        const path = `M ${p.x1} ${p.y1} C ${midX} ${p.y1}, ${midX} ${p.y2}, ${p.x2} ${p.y2}`;
        return (
          <g key={p.id}>
            <path
              d={path}
              fill="none"
              stroke={p.color}
              strokeOpacity="0.28"
              strokeWidth="1.5"
              strokeDasharray="4 4"
            />
            <circle r="4.5" fill={p.color} filter="url(#glow-packet)">
              <animateMotion dur="0.65s" repeatCount="1" fill="freeze" path={path} />
            </circle>
          </g>
        );
      })}
    </svg>
  );
};
