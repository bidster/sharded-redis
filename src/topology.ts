import { lookup } from "node:dns/promises";
import type { ClusterNode } from "ioredis";
import type { RedisShardConfig, RedisShardConnectionTarget, ResolvedRedisShardConfig } from "./types.js";

export class RedisTopology {
  readonly #shards: readonly RedisShardConfig[];

  public constructor(shards: readonly RedisShardConfig[]) {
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

    this.#shards = [...shards];
  }

  public shards(): readonly RedisShardConfig[] {
    return this.#shards;
  }

  public shardCount(): number {
    return this.#shards.length;
  }

  public shardAt(index: number): RedisShardConfig {
    return this.#shards[index]!;
  }
}

export class RedisDnsResolver {
  public async resolveShard(shard: RedisShardConfig): Promise<ResolvedRedisShardConfig> {
    const dns = shard.dns;
    if (!dns) {
      return {
        ...shard,
        resolvedTargetSummary: summarizeShardTarget(shard)
      };
    }

    if (shard.backend.kind === "standalone") {
      const resolved = await resolveTarget(
        shard.backend.options.host ?? "127.0.0.1",
        shard.backend.options.port ?? 6379,
        dns
      );
      return {
        ...shard,
        backend: {
          kind: "standalone",
          options: {
            ...shard.backend.options,
            host: resolved.host,
            port: resolved.port
          }
        },
        resolvedTargetSummary: `${resolved.host}:${resolved.port}`
      };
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

    return {
      ...shard,
      backend,
      resolvedTargetSummary: nodes.map((node) => `${node.host}:${node.port}`).join(",")
    };
  }
}

async function resolveTarget(
  host: string,
  port: number,
  dns: NonNullable<RedisShardConfig["dns"]>
): Promise<RedisShardConnectionTarget> {
  const resolved = await lookup(host, {
    family: dns.family,
    hints: dns.hints,
    all: dns.all ?? false
  });

  if (Array.isArray(resolved)) {
    const first = resolved[0];
    if (!first) {
      throw new Error(`DNS lookup for "${host}" returned no records.`);
    }
    return {
      host: first.address,
      port
    };
  }

  return {
    host: resolved.address,
    port
  };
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
