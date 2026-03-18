import { describe, expect, it } from "vitest";
import { ShardedRedis } from "../../src/sharded-redis.js";

const RUN_MIXED_TOPOLOGY_TESTS = process.env.REDIS_MIXED_INTEGRATION === "1";
const describeIfMixed = RUN_MIXED_TOPOLOGY_TESTS ? describe : describe.skip;

describeIfMixed("mixed standalone + cluster topology", () => {
  it("routes same-hashtag keys inside the mixed topology", async () => {
    const client = new ShardedRedis({
      lazyConnect: true,
      shards: [
        {
          id: "standalone",
          backend: {
            kind: "standalone",
            options: {
              host: process.env.REDIS_STANDALONE_HOST ?? "127.0.0.1",
              port: Number(process.env.REDIS_STANDALONE_PORT ?? "6379")
            }
          }
        },
        {
          id: "cluster",
          backend: {
            kind: "cluster",
            nodes: [
              {
                host: process.env.REDIS_CLUSTER_NODE_1_HOST ?? "127.0.0.1",
                port: Number(process.env.REDIS_CLUSTER_NODE_1_PORT ?? "7000")
              }
            ]
          }
        }
      ]
    });

    await client.connect();

    await client.set("mixed:{42}:a", "A");
    await client.set("mixed:{42}:b", "B");
    const values = await client.mget("mixed:{42}:a", "mixed:{42}:b");

    expect(values).toEqual(["A", "B"]);
    await client.quit();
  });
});
