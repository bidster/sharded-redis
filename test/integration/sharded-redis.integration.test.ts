import { afterEach, describe, expect, it } from "vitest";
import { ShardedRedis } from "../../src/sharded-redis.js";
import { hasContainerRuntime, startStandaloneRedis } from "./helpers/redis-testcontainers.js";

const startedContainers: Array<{ stop(): Promise<unknown> }> = [];
const CAN_RUN_CONTAINERS = await hasContainerRuntime();

afterEach(async () => {
  await Promise.all(startedContainers.splice(0).reverse().map((container) => container.stop()));
});

const describeIfContainerRuntime = CAN_RUN_CONTAINERS ? describe : describe.skip;

describeIfContainerRuntime("ShardedRedis integration", () => {
  it("routes same-hashtag keys to the same standalone shard", async () => {
    const alpha = await startStandaloneRedis();
    const beta = await startStandaloneRedis();
    startedContainers.push(alpha.container, beta.container);

    const client = new ShardedRedis({
      lazyConnect: true,
      shards: [
        {
          id: "alpha",
          backend: {
            kind: "standalone",
            options: { host: alpha.host, port: alpha.port }
          }
        },
        {
          id: "beta",
          backend: {
            kind: "standalone",
            options: { host: beta.host, port: beta.port }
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
