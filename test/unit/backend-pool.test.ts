import { describe, expect, it } from "vitest";
import { RedisBackendPool } from "../../src/backend-pool.js";
import { RedisTopology } from "../../src/topology.js";
import type { RedisShardConfig, ResolvedRedisShardConfig, ShardedRedisEvents } from "../../src/types.js";
import { FakeRedisBackendFactory } from "./helpers/fakes.js";

class StubResolver {
  #calls = 0;

  public async resolveSource(shard: RedisShardConfig): Promise<ResolvedRedisShardConfig[]> {
    if (shard.backend.kind !== "standalone") {
      throw new Error("StubResolver only supports standalone shards in tests.");
    }

    this.#calls += 1;
    const hosts = this.#calls === 1 ? ["10.0.0.1", "10.0.0.2"] : ["10.0.0.1", "10.0.0.3"];
    const port = shard.backend.options.port ?? 6379;

    return hosts.map((host) => ({
      ...shard,
      id: `${shard.id}@${host}:${port}`,
      sourceId: shard.id,
      backend: {
        kind: "standalone" as const,
        options: {
          ...shard.backend.options,
          host
        }
      },
      resolvedTargetSummary: `${host}:${port}`
    }));
  }
}

describe("RedisBackendPool", () => {
  it("reuses unchanged expanded shards and only swaps changed addresses", async () => {
    const factory = new FakeRedisBackendFactory();
    const resolver = new StubResolver();
    const events: Array<{ name: keyof ShardedRedisEvents; args: unknown[] }> = [];
    const topology = new RedisTopology(
      [
        {
          id: "alpha",
          backend: {
            kind: "standalone",
            options: { host: "cache.internal", port: 6379 }
          },
          dns: { all: true }
        }
      ],
      resolver as never
    );

    const pool = new RedisBackendPool({
      topology,
      factory,
      emitEvent: (name, ...args) => {
        events.push({ name, args });
      }
    });

    await pool.connectAll();
    await pool.triggerRefresh("alpha@10.0.0.1:6379");

    expect(factory.created.map((item) => item.config.id)).toEqual([
      "alpha@10.0.0.1:6379",
      "alpha@10.0.0.2:6379",
      "alpha@10.0.0.3:6379"
    ]);
    expect(factory.created[1]?.client.status).toBe("end");
    expect(factory.created[0]?.client.status).toBe("ready");
    expect(factory.created[2]?.client.status).toBe("ready");
    expect(events.some((event) => event.name === "topologyRefresh")).toBe(true);
  });
});
