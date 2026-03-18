import { lookup } from "node:dns/promises";
import type { ClusterNode } from "ioredis";
import type {
  RedisDnsDiscoveryOptions,
  RedisShardConfig,
  RedisShardConnectionTarget,
  RedisTopologyRefreshResult,
  ResolvedRedisShardConfig
} from "./types.js";

interface EffectiveTopologyState {
  readonly shards: ResolvedRedisShardConfig[];
  readonly shardById: ReadonlyMap<string, ResolvedRedisShardConfig>;
  readonly sourceIdByShardId: ReadonlyMap<string, string>;
}

export class RedisTopology {
  readonly #sources: readonly RedisShardConfig[];
  readonly #resolver: RedisDnsResolver;
  #state: EffectiveTopologyState | undefined;
  #initialization: Promise<EffectiveTopologyState> | undefined;

  public constructor(shards: readonly RedisShardConfig[], resolver = new RedisDnsResolver()) {
    if (shards.length === 0) {
      throw new Error("At least one shard must be configured.");
    }

    const shardIds = new Set<string>();
    for (const shard of shards) {
      if (shardIds.has(shard.id)) {
        throw new Error(`Duplicate shard id "${shard.id}".`);
      }
      shardIds.add(shard.id);
    }

    this.#sources = [...shards];
    this.#resolver = resolver;
  }

  public configuredShards(): readonly RedisShardConfig[] {
    return this.#sources;
  }

  public async shards(): Promise<readonly ResolvedRedisShardConfig[]> {
    return (await this.snapshot()).shards;
  }

  public async shardCount(): Promise<number> {
    return (await this.snapshot()).shards.length;
  }

  public async shardAt(index: number): Promise<ResolvedRedisShardConfig> {
    return (await this.snapshot()).shards[index]!;
  }

  public async shardById(shardId: string): Promise<ResolvedRedisShardConfig | undefined> {
    return (await this.snapshot()).shardById.get(shardId);
  }

  public async sourceIdForShardId(shardId: string): Promise<string> {
    const sourceId = (await this.snapshot()).sourceIdByShardId.get(shardId);
    if (!sourceId) {
      throw new Error(`Unknown shard "${shardId}".`);
    }

    return sourceId;
  }

  public async initialize(): Promise<void> {
    await this.snapshot();
  }

  public async refreshByShardId(shardId: string): Promise<RedisTopologyRefreshResult> {
    const previousState = await this.snapshot();
    const sourceId = previousState.sourceIdByShardId.get(shardId);
    if (!sourceId) {
      throw new Error(`Unknown shard "${shardId}".`);
    }

    const currentBySource = new Map<string, ResolvedRedisShardConfig[]>();
    for (const shard of previousState.shards) {
      const sourceShards = currentBySource.get(shard.sourceId) ?? [];
      sourceShards.push(shard);
      currentBySource.set(shard.sourceId, sourceShards);
    }

    const previousSourceShards = currentBySource.get(sourceId) ?? [];
    const source = this.#sources.find((item) => item.id === sourceId);
    if (!source) {
      throw new Error(`Unknown source shard "${sourceId}".`);
    }

    const nextSourceShards = await this.#resolver.resolveSource(source);
    currentBySource.set(sourceId, nextSourceShards);

    const nextState = createState([...currentBySource.values()].flat());
    this.#state = nextState;

    const previousIds = new Set(previousSourceShards.map((item) => item.id));
    const nextIds = new Set(nextSourceShards.map((item) => item.id));

    return {
      sourceId,
      addedShardIds: [...nextIds].filter((id) => !previousIds.has(id)),
      removedShardIds: [...previousIds].filter((id) => !nextIds.has(id)),
      retainedShardIds: [...nextIds].filter((id) => previousIds.has(id)),
      currentShards: nextSourceShards
    };
  }

  private async snapshot(): Promise<EffectiveTopologyState> {
    if (this.#state) {
      return this.#state;
    }

    if (!this.#initialization) {
      this.#initialization = this.createInitialState();
    }

    this.#state = await this.#initialization;
    return this.#state;
  }

  private async createInitialState(): Promise<EffectiveTopologyState> {
    const resolved = await Promise.all(this.#sources.map((source) => this.#resolver.resolveSource(source)));
    return createState(resolved.flat());
  }
}

export class RedisDnsResolver {
  public async resolveSource(shard: RedisShardConfig): Promise<ResolvedRedisShardConfig[]> {
    const dns = shard.dns;
    if (!dns) {
      return [
        {
          ...shard,
          sourceId: shard.id,
          resolvedTargetSummary: summarizeShardTarget(shard)
        }
      ];
    }

    if (shard.backend.kind === "standalone") {
      const targets = dns.all
        ? await resolveTargets(shard.backend.options.host ?? "127.0.0.1", shard.backend.options.port ?? 6379, dns)
        : [await resolveTarget(shard.backend.options.host ?? "127.0.0.1", shard.backend.options.port ?? 6379, dns)];

      return targets.map((target) => {
        const shardId = dns.all ? `${shard.id}@${target.host}:${target.port}` : shard.id;
        return {
          ...shard,
          id: shardId,
          sourceId: shard.id,
          backend: {
            kind: "standalone" as const,
            options: {
              ...shard.backend.options,
              host: target.host,
              port: target.port
            }
          },
          resolvedTargetSummary: `${target.host}:${target.port}`
        };
      });
    }

    const nodes = await Promise.all(
      shard.backend.nodes.map(async (node) => {
        const address = asClusterNodeAddress(node);
        const resolved = await resolveTarget(address.host, address.port, dns);
        return {
          ...address,
          host: resolved.host,
          port: resolved.port
        };
      })
    );

    const backend = shard.backend.options
      ? {
          kind: "cluster" as const,
          nodes,
          options: shard.backend.options
        }
      : {
          kind: "cluster" as const,
          nodes
        };

    return [
      {
        ...shard,
        sourceId: shard.id,
        backend,
        resolvedTargetSummary: nodes.map((node) => `${node.host}:${node.port}`).join(",")
      }
    ];
  }
}

function createState(shards: readonly ResolvedRedisShardConfig[]): EffectiveTopologyState {
  const sortedShards = [...shards].sort((left, right) => left.id.localeCompare(right.id));
  const shardById = new Map<string, ResolvedRedisShardConfig>();
  const sourceIdByShardId = new Map<string, string>();

  for (const shard of sortedShards) {
    if (shardById.has(shard.id)) {
      throw new Error(`Duplicate effective shard id "${shard.id}".`);
    }
    shardById.set(shard.id, shard);
    sourceIdByShardId.set(shard.id, shard.sourceId);
  }

  return {
    shards: sortedShards,
    shardById,
    sourceIdByShardId
  };
}

async function resolveTarget(
  host: string,
  port: number,
  dns: RedisDnsDiscoveryOptions
): Promise<RedisShardConnectionTarget> {
  const resolved = await lookup(host, {
    family: dns.family,
    hints: dns.hints,
    all: false
  });

  return {
    host: resolved.address,
    port
  };
}

async function resolveTargets(
  host: string,
  port: number,
  dns: RedisDnsDiscoveryOptions
): Promise<RedisShardConnectionTarget[]> {
  const resolved = await lookup(host, {
    family: dns.family,
    hints: dns.hints,
    all: true
  });

  const uniqueAddresses = [...new Set(resolved.map((item) => item.address))].sort((left, right) => left.localeCompare(right));
  if (uniqueAddresses.length === 0) {
    throw new Error(`DNS lookup for "${host}" returned no records.`);
  }

  return uniqueAddresses.map((address) => ({
    host: address,
    port
  }));
}

function summarizeShardTarget(shard: RedisShardConfig): string {
  if (shard.backend.kind === "standalone") {
    return `${shard.backend.options.host ?? "127.0.0.1"}:${shard.backend.options.port ?? 6379}`;
  }

  return shard.backend.nodes.map((node) => {
    const address = asClusterNodeAddress(node);
    return `${address.host}:${address.port}`;
  }).join(",");
}

function asClusterNodeAddress(node: ClusterNode): { host: string; port: number } {
  if (typeof node === "object" && node !== null) {
    return {
      host: node.host ?? "127.0.0.1",
      port: node.port ?? 6379
    };
  }

  throw new Error("Cluster shard nodes must be configured as { host, port } objects.");
}
