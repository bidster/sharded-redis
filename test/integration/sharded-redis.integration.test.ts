import { describe, expect, it } from "vitest";
import { ShardedRedis } from "../../src/sharded-redis.js";

const RUN_INTEGRATION_TESTS = process.env.REDIS_INTEGRATION === "1";
const describeIfIntegration = RUN_INTEGRATION_TESTS ? describe : describe.skip;

describeIfIntegration("ShardedRedis integration", () => {
  it("routes same-hashtag keys to the same standalone shard", async () => {
    const client = new ShardedRedis({
      lazyConnect: true,
      shards: [
        {
          id: "alpha",
          backend: {
            kind: "standalone",
            options: { host: process.env.REDIS_SHARD_1_HOST ?? "127.0.0.1", port: Number(process.env.REDIS_SHARD_1_PORT ?? "6379") }
          }
        },
        {
          id: "beta",
          backend: {
            kind: "standalone",
            options: { host: process.env.REDIS_SHARD_2_HOST ?? "127.0.0.1", port: Number(process.env.REDIS_SHARD_2_PORT ?? "6380") }
          }
        }
      ]
    });

    await client.connect();
    await client.set("integration:{42}:a", "A");
    await client.set("integration:{42}:b", "B");

    const values = await client.mget("integration:{42}:a", "integration:{42}:b");
    expect(values).toEqual(["A", "B"]);

    await client.quit();
  });
});
