import { describe, expect, it } from "vitest";
import { ShardedRedis } from "../../src/sharded-redis.js";

const RUN_CLUSTER_TESTS = process.env.REDIS_CLUSTER_INTEGRATION === "1";
const describeIfCluster = RUN_CLUSTER_TESTS ? describe : describe.skip;

describeIfCluster("cluster shard topology", () => {
  it("supports a cluster-backed shard entry", async () => {
    const client = new ShardedRedis({
      lazyConnect: true,
      shards: [
        {
          id: "cluster-a",
          backend: {
            kind: "cluster",
            nodes: [
              {
                host: process.env.REDIS_CLUSTER_NODE_1_HOST ?? "127.0.0.1",
                port: Number(process.env.REDIS_CLUSTER_NODE_1_PORT ?? "7000")
              }
            ]
          }
        },
        {
          id: "cluster-b",
          backend: {
            kind: "cluster",
            nodes: [
              {
                host: process.env.REDIS_CLUSTER_NODE_2_HOST ?? "127.0.0.1",
                port: Number(process.env.REDIS_CLUSTER_NODE_2_PORT ?? "7001")
              }
            ]
          }
        }
      ]
    });

    await client.connect();
    await client.set("cluster:{42}:a", "A");
    await client.set("cluster:{42}:b", "B");

    const values = await client.mget("cluster:{42}:a", "cluster:{42}:b");
    expect(values).toEqual(["A", "B"]);

    await client.quit();
  });
});
