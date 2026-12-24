/**
 * Authentic Apache Kafka Murmur2 hash implementation.
 * Matches org.apache.kafka.common.utils.Utils.murmur2(byte[])
 * and DefaultPartitioner: toPositive(murmur2(keyBytes)) % numPartitions
 */
export function kafkaMurmur2(key: string): number {
  const encoder = new TextEncoder();
  const data = encoder.encode(key);
  const length = data.length;
  const seed = 0x9747b28c;
  const m = 0x5bd1e995;
  const r = 24;

  let h = (seed ^ length) | 0;
  const length4 = length >> 2;

  for (let i = 0; i < length4; i++) {
    const i4 = i << 2;
    let k =
      ((data[i4] & 0xff) |
        ((data[i4 + 1] & 0xff) << 8) |
        ((data[i4 + 2] & 0xff) << 16) |
        ((data[i4 + 3] & 0xff) << 24)) |
      0;

    k = Math.imul(k, m);
    k ^= k >>> r;
    k = Math.imul(k, m);
    h = Math.imul(h, m);
    h ^= k;
  }

  const rem = length % 4;
  const base = length & ~3;
  if (rem === 3) {
    h ^= (data[base + 2] & 0xff) << 16;
    h ^= (data[base + 1] & 0xff) << 8;
    h ^= data[base] & 0xff;
    h = Math.imul(h, m);
  } else if (rem === 2) {
    h ^= (data[base + 1] & 0xff) << 8;
    h ^= data[base] & 0xff;
    h = Math.imul(h, m);
  } else if (rem === 1) {
    h ^= data[base] & 0xff;
    h = Math.imul(h, m);
  }

  h ^= h >>> 13;
  h = Math.imul(h, m);
  h ^= h >>> 15;

  return h | 0;
}

export function toPositive(n: number): number {
  return n & 0x7fffffff;
}

export function getPartitionPreview(
  key: string,
  partitionCount: number
): { signedHash: number; positiveHash: number; partition: number } {
  const signedHash = kafkaMurmur2(key);
  const positiveHash = toPositive(signedHash);
  const partition = partitionCount > 0 ? positiveHash % partitionCount : 0;
  return { signedHash, positiveHash, partition };
}
