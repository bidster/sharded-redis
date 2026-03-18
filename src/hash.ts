const REDIS_CLUSTER_CRC16 = new Uint16Array([
  0x0000, 0x1021, 0x2042, 0x3063, 0x4084, 0x50a5, 0x60c6, 0x70e7,
  0x8108, 0x9129, 0xa14a, 0xb16b, 0xc18c, 0xd1ad, 0xe1ce, 0xf1ef
]);

export function extractHashTag(key: string): string {
  const start = key.indexOf("{");
  if (start === -1) {
    return key;
  }

  const end = key.indexOf("}", start + 1);
  if (end === -1 || end === start + 1) {
    return key;
  }

  return key.slice(start + 1, end);
}

export function computeShardHash(input: string): number {
  let crc = 0;

  for (let index = 0; index < input.length; index += 1) {
    const value = input.charCodeAt(index);
    const upper = REDIS_CLUSTER_CRC16[((crc >> 12) ^ (value >> 4)) & 0x0f]!;
    crc = ((crc << 4) & 0xffff) ^ upper;

    const lower = REDIS_CLUSTER_CRC16[((crc >> 12) ^ (value & 0x0f)) & 0x0f]!;
    crc = ((crc << 4) & 0xffff) ^ lower;
  }

  return crc & 0xffff;
}

export function resolveShardIndex(key: string, shardCount: number): number {
  if (shardCount <= 0) {
    throw new Error("Shard count must be greater than zero.");
  }

  return computeShardHash(extractHashTag(key)) % shardCount;
}
