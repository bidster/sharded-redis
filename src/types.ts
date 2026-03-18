import type { EventEmitter } from "node:events";
import type { ClusterNode, ClusterOptions, RedisOptions } from "ioredis";

export type RedisArgument = string | number | Buffer;
export type RedisArguments = RedisArgument[];
export type ShardedRedisCommandMethod = (...args: RedisArguments) => Promise<unknown>;

export interface RedisDnsDiscoveryOptions {
  family?: 4 | 6;
  hints?: number;
  all?: boolean;
}

export interface RedisShardConnectionTarget {
  host: string;
  port: number;
}

export interface RedisStandaloneShardConfig {
  kind: "standalone";
  options: RedisOptions;
}

export interface RedisClusterShardConfig {
  kind: "cluster";
  nodes: ClusterNode[];
  options?: ClusterOptions;
}

export type RedisShardBackendConfig =
  | RedisStandaloneShardConfig
  | RedisClusterShardConfig;

export interface RedisShardConfig {
  id: string;
  backend: RedisShardBackendConfig;
  dns?: RedisDnsDiscoveryOptions;
}

export interface ShardedRedisOptions {
  shards: RedisShardConfig[];
  keyPrefix?: string;
  lazyConnect?: boolean;
  name?: string;
  onTopologyRefreshError?: (error: Error, shardId: string) => void;
  backendFactory?: RedisBackendFactory;
}

export interface RedisBackendClient extends EventEmitter {
  readonly status: string;
  connect(): Promise<void>;
  call(command: string, args: RedisArguments): Promise<unknown>;
  createPipeline(commands?: ReadonlyArray<readonly [string, ...RedisArguments]>): RedisBatchExecutor;
  createMulti(commands?: ReadonlyArray<readonly [string, ...RedisArguments]>): RedisBatchExecutor;
  disconnect(reconnect?: boolean): void;
  quit(): Promise<"OK">;
}

export interface RedisBatchExecutor {
  add(command: string, args: RedisArguments): void;
  exec(): Promise<Array<[Error | null, unknown]>>;
  length(): number;
}

export interface ResolvedRedisShardConfig extends RedisShardConfig {
  sourceId: string;
  resolvedTargetSummary: string;
}

export interface RedisTopologyRefreshResult {
  sourceId: string;
  addedShardIds: string[];
  removedShardIds: string[];
  retainedShardIds: string[];
  currentShards: ResolvedRedisShardConfig[];
}

export interface RedisBackendFactory {
  create(config: ResolvedRedisShardConfig): RedisBackendClient;
}

export interface ShardedRedisEvents {
  connect: [];
  ready: [];
  close: [];
  reconnecting: [number?];
  end: [];
  error: [Error];
  topologyRefresh: [RedisTopologyRefreshResult];
  topologyRefreshError: [Error, string];
}
