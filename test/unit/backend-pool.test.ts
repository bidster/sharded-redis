import { describe, expect, it } from "vitest";
import { RedisBackendPool } from "../../src/backend-pool.js";
import { RedisTopology } from "../../src/topology.js";
import type { RedisShardConfig, ResolvedRedisShardConfig, ShardedRedisEvents } from "../../src/types.js";
import { FakeRedisBackendFactory } from "./helpers/fakes.js";

class StubResolver {
  public readonly resolvedTargets: string[] = [];
  #index = 0;
  readonly #hosts: string[];

  public constructor(hosts: string[]) {
    this.#hosts = hosts;
  }

  public async resolveShard(shard: RedisShardConfig): Promise<ResolvedRedisShardConfig> {
    const host = this.#hosts[this.#index] ?? this.#hosts[this.#hosts.length - 1]!;
    this.#index += 1;
    this.resolvedTargets.push(host);
    if (shard.backend.kind !== "standalone") {
      throw new Error("StubResolver only supports standalone shards in tests.");
    }

    return {
      ...shard,
      backend: {
        kind: "standalone",
        options: {
          ...shard.backend.options,
          host
        }
      },
      resolvedTargetSummary: `${host}:${shard.backend.options.port ?? 6379}`
    };
  }
}

describe("RedisBackendPool", () => {
  it("rebuilds a shard client after refresh with the new resolved target", async () => {
    const factory = new FakeRedisBackendFactory();
    const resolver = new StubResolver(["10.0.0.1", "10.0.0.2"]);
    const events: Array<{ name: keyof ShardedRedisEvents; args: unknown[] }> = [];

    const pool = new RedisBackendPool({
      topology: new RedisTopology([
        {
          id: "alpha",
          backend: {
            kind: "standalone",
            options: { host: "cache.internal", port: 6379 }
          },
          dns: {}
        }
      ]),
      factory,
      resolver: resolver as never,
      emitEvent: (name, ...args) => {
        events.push({ name, args });
      }
    });

    await pool.getClient("alpha");
    await pool.triggerRefresh("alpha");

    expect(factory.created).toHaveLength(2);
    expect(factory.created[0]?.config.backend.kind).toBe("standalone");
    expect(factory.created[1]?.config.backend.kind).toBe("standalone");
    expect(factory.created[0]?.config.resolvedTargetSummary).toBe("10.0.0.1:6379");
    expect(factory.created[1]?.config.resolvedTargetSummary).toBe("10.0.0.2:6379");
    expect(events.some((event) => event.name === "topologyRefresh")).toBe(true);
  });
});
