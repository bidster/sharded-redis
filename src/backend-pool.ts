import { DnsRefreshError } from "./errors.js";
import { DefaultRedisBackendFactory } from "./backend.js";
import type {
  RedisBackendClient,
  RedisBackendFactory,
  RedisShardConfig,
  ResolvedRedisShardConfig,
  ShardedRedisEvents
} from "./types.js";
import { RedisDnsResolver, RedisTopology } from "./topology.js";

interface BackendRecord {
  readonly shard: RedisShardConfig;
  resolved: ResolvedRedisShardConfig;
  client: RedisBackendClient;
}

type EmitEvent = <K extends keyof ShardedRedisEvents>(event: K, ...args: ShardedRedisEvents[K]) => void;

export class RedisBackendPool {
  readonly #factory: RedisBackendFactory;
  readonly #resolver: RedisDnsResolver;
  readonly #topology: RedisTopology;
  readonly #records = new Map<string, BackendRecord>();
  readonly #emitEvent: EmitEvent;
  readonly #refreshInFlight = new Map<string, Promise<void>>();

  public constructor(options: {
    topology: RedisTopology;
    factory?: RedisBackendFactory;
    resolver?: RedisDnsResolver;
    emitEvent: EmitEvent;
  }) {
    this.#topology = options.topology;
    this.#factory = options.factory ?? new DefaultRedisBackendFactory();
    this.#resolver = options.resolver ?? new RedisDnsResolver();
    this.#emitEvent = options.emitEvent;
  }

  public async connectAll(): Promise<void> {
    for (const shard of this.#topology.shards()) {
      await this.ensureClient(shard.id);
    }
  }

  public shardIds(): string[] {
    return this.#topology.shards().map((shard) => shard.id);
  }

  public shardCount(): number {
    return this.#topology.shardCount();
  }

  public shardAt(index: number): RedisShardConfig {
    return this.#topology.shardAt(index);
  }

  public async getClient(shardId: string): Promise<RedisBackendClient> {
    const record = await this.ensureClient(shardId);
    return record.client;
  }

  public async triggerRefresh(shardId: string): Promise<void> {
    if (this.#refreshInFlight.has(shardId)) {
      await this.#refreshInFlight.get(shardId);
      return;
    }

    const refreshPromise = this.refreshShard(shardId)
      .catch((error) => {
        const refreshError = new DnsRefreshError(shardId, asError(error));
        this.#emitEvent("topologyRefreshError", refreshError, shardId);
        throw refreshError;
      })
      .finally(() => {
        this.#refreshInFlight.delete(shardId);
      });

    this.#refreshInFlight.set(shardId, refreshPromise);
    await refreshPromise;
  }

  public async disconnectAll(): Promise<void> {
    for (const record of this.#records.values()) {
      record.client.disconnect(false);
    }
  }

  public async quitAll(): Promise<void> {
    await Promise.all([...this.#records.values()].map((record) => record.client.quit()));
  }

  private async ensureClient(shardId: string): Promise<BackendRecord> {
    const existing = this.#records.get(shardId);
    if (existing) {
      return existing;
    }

    const shard = this.#topology.shards().find((item) => item.id === shardId);
    if (!shard) {
      throw new Error(`Unknown shard "${shardId}".`);
    }

    const resolved = await this.#resolver.resolveShard(shard);
    const client = this.#factory.create(resolved);
    this.bindClientEvents(shard.id, client);
    const record: BackendRecord = { shard, resolved, client };
    this.#records.set(shardId, record);
    return record;
  }

  private async refreshShard(shardId: string): Promise<void> {
    const existing = await this.ensureClient(shardId);
    const resolved = await this.#resolver.resolveShard(existing.shard);
    const nextClient = this.#factory.create(resolved);
    this.bindClientEvents(shardId, nextClient);
    this.#records.set(shardId, {
      shard: existing.shard,
      resolved,
      client: nextClient
    });
    existing.client.disconnect(false);
    this.#emitEvent("topologyRefresh", shardId);
  }

  private bindClientEvents(shardId: string, client: RedisBackendClient): void {
    client.on("connect", () => this.#emitEvent("connect"));
    client.on("ready", () => this.#emitEvent("ready"));
    client.on("close", () => this.#emitEvent("close"));
    client.on("reconnecting", (delay?: number) => this.#emitEvent("reconnecting", delay));
    client.on("end", () => this.#emitEvent("end"));
    client.on("error", (error: Error) => {
      const eventError = Object.assign(error, { shardId });
      this.#emitEvent("error", eventError);
    });
  }
}

function asError(value: unknown): Error {
  if (value instanceof Error) {
    return value;
  }

  return new Error(String(value));
}
