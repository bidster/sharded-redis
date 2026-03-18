import { DnsRefreshError } from "./errors.js";
import { DefaultRedisBackendFactory } from "./backend.js";
import type {
  RedisBackendClient,
  RedisBackendFactory,
  RedisTopologyRefreshResult,
  ResolvedRedisShardConfig,
  ShardedRedisEvents
} from "./types.js";
import { RedisTopology } from "./topology.js";

interface BackendRecord {
  resolved: ResolvedRedisShardConfig;
  client: RedisBackendClient;
}

type EmitEvent = <K extends keyof ShardedRedisEvents>(event: K, ...args: ShardedRedisEvents[K]) => void;

export class RedisBackendPool {
  readonly #factory: RedisBackendFactory;
  readonly #topology: RedisTopology;
  readonly #records = new Map<string, BackendRecord>();
  readonly #emitEvent: EmitEvent;
  readonly #refreshInFlight = new Map<string, Promise<void>>();
  #isConnected = false;

  public constructor(options: {
    topology: RedisTopology;
    factory?: RedisBackendFactory;
    emitEvent: EmitEvent;
  }) {
    this.#topology = options.topology;
    this.#factory = options.factory ?? new DefaultRedisBackendFactory();
    this.#emitEvent = options.emitEvent;
  }

  public async connectAll(): Promise<void> {
    await this.#topology.initialize();
    for (const shard of await this.#topology.shards()) {
      const record = await this.ensureClient(shard.id);
      if (shouldConnectClient(record.client)) {
        await record.client.connect();
      }
    }
    this.#isConnected = true;
  }

  public async getClient(shardId: string): Promise<RedisBackendClient> {
    const record = await this.ensureClient(shardId);
    return record.client;
  }

  public async triggerRefresh(shardId: string): Promise<void> {
    const sourceId = await this.#topology.sourceIdForShardId(shardId);
    if (this.#refreshInFlight.has(sourceId)) {
      await this.#refreshInFlight.get(sourceId);
      return;
    }

    const refreshPromise = this.refreshSource(shardId)
      .catch((error) => {
        const refreshError = new DnsRefreshError(sourceId, asError(error));
        this.#emitEvent("topologyRefreshError", refreshError, sourceId);
        throw refreshError;
      })
      .finally(() => {
        this.#refreshInFlight.delete(sourceId);
      });

    this.#refreshInFlight.set(sourceId, refreshPromise);
    await refreshPromise;
  }

  public async disconnectAll(): Promise<void> {
    for (const record of this.#records.values()) {
      record.client.disconnect(false);
    }
    this.#isConnected = false;
  }

  public async quitAll(): Promise<void> {
    await Promise.all([...this.#records.values()].map((record) => record.client.quit()));
    this.#isConnected = false;
  }

  private async ensureClient(shardId: string): Promise<BackendRecord> {
    const existing = this.#records.get(shardId);
    if (existing) {
      return existing;
    }

    const resolved = await this.#topology.shardById(shardId);
    if (!resolved) {
      throw new Error(`Unknown shard "${shardId}".`);
    }

    const client = this.#factory.create(resolved);
    this.bindClientEvents(resolved.id, client);
    const record: BackendRecord = { resolved, client };
    this.#records.set(shardId, record);
    if (this.#isConnected && shouldConnectClient(client)) {
      await client.connect();
    }
    return record;
  }

  private async refreshSource(shardId: string): Promise<void> {
    const refresh = await this.#topology.refreshByShardId(shardId);
    this.dropRemovedShards(refresh.removedShardIds);
    await this.replaceChangedShards(refresh.currentShards);
    await this.createAddedShards(refresh);
    this.#emitEvent("topologyRefresh", refresh);
  }

  private dropRemovedShards(shardIds: readonly string[]): void {
    for (const shardId of shardIds) {
      const record = this.#records.get(shardId);
      if (!record) {
        continue;
      }

      record.client.disconnect(false);
      this.#records.delete(shardId);
    }
  }

  private async replaceChangedShards(shards: readonly ResolvedRedisShardConfig[]): Promise<void> {
    for (const shard of shards) {
      const existing = this.#records.get(shard.id);
      if (!existing) {
        continue;
      }

      if (existing.resolved.resolvedTargetSummary === shard.resolvedTargetSummary) {
        existing.resolved = shard;
        continue;
      }

      const client = this.#factory.create(shard);
      this.bindClientEvents(shard.id, client);
      if (this.#isConnected && shouldConnectClient(client)) {
        await client.connect();
      }
      existing.client.disconnect(false);
      this.#records.set(shard.id, {
        resolved: shard,
        client
      });
    }
  }

  private async createAddedShards(refresh: RedisTopologyRefreshResult): Promise<void> {
    for (const shardId of refresh.addedShardIds) {
      await this.ensureClient(shardId);
    }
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

function shouldConnectClient(client: RedisBackendClient): boolean {
  return !CONNECTED_CLIENT_STATUSES.has(client.status);
}

const CONNECTED_CLIENT_STATUSES = new Set([
  "connecting",
  "connect",
  "ready",
  "reconnecting"
]);
