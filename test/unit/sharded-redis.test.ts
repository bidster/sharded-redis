import { describe, expect, it } from "vitest";
import { ShardedRedis } from "../../src/sharded-redis.js";
import { CrossShardCommandError } from "../../src/errors.js";
import { FakeRedisBackendFactory } from "./helpers/fakes.js";

function createClient(factory = new FakeRedisBackendFactory()): {
  client: ShardedRedis;
  factory: FakeRedisBackendFactory;
} {
  const client = new ShardedRedis({
    lazyConnect: true,
    backendFactory: factory,
    shards: [
      {
        id: "alpha",
        backend: {
          kind: "standalone",
          options: { host: "127.0.0.1", port: 6379 }
        }
      },
      {
        id: "beta",
        backend: {
          kind: "standalone",
          options: { host: "127.0.0.1", port: 6380 }
        }
      }
    ]
  });

  return { client, factory };
}

describe("ShardedRedis", () => {
  it("dispatches proxy methods as redis commands", async () => {
    const { client, factory } = createClient();
    const result = await client.get("profile:{42}");

    expect(result).toBe("get:profile:{42}");
    expect(factory.created).toHaveLength(1);
    expect(factory.created[0]?.client.calls).toEqual([
      {
        command: "get",
        args: ["profile:{42}"]
      }
    ]);
  });

  it("executes single-shard pipelines", async () => {
    const { client, factory } = createClient();
    const pipeline = client.pipeline();
    pipeline.add("set", "profile:{42}", "1");
    pipeline.add("get", "profile:{42}");

    const result = await pipeline.exec();

    expect(result).toEqual([
      [null, "set:profile:{42}|1"],
      [null, "get:profile:{42}"]
    ]);
    expect(factory.created[0]?.client.batchExecutions).toHaveLength(1);
  });

  it("rejects cross-shard multi-key commands before dispatch", async () => {
    const { client, factory } = createClient();

    await expect(client.mget("profile:{1}", "profile:{2}")).rejects.toBeInstanceOf(CrossShardCommandError);
    expect(factory.created).toHaveLength(0);
  });

  it("triggers a topology refresh on connection-like failures", async () => {
    const { client, factory } = createClient();
    await client.connect();

    const firstClient = factory.created[0]?.client;
    firstClient!.failWith = new Error("ECONNREFUSED");

    await expect(client.get("profile:{42}")).rejects.toThrow("ECONNREFUSED");
    expect(factory.created).toHaveLength(2);
  });
});
