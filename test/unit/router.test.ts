import { describe, expect, it } from "vitest";
import { CrossShardCommandError, UnsupportedCommandError, UnsupportedModeError } from "../../src/errors.js";
import { RedisCommandRouter } from "../../src/router.js";
import { RedisTopology } from "../../src/topology.js";

function createRouter(): RedisCommandRouter {
  return new RedisCommandRouter(
    new RedisTopology([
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
    ])
  );
}

describe("RedisCommandRouter", () => {
  it("routes single-key commands by hashtag", async () => {
    const router = createRouter();
    const left = await router.route("get", ["order:{42}:state"]);
    const right = await router.route("set", ["order:{42}:lock", "1"]);
    expect(left.shardId).toBe(right.shardId);
  });

  it("rejects multi-key commands that span multiple shards", async () => {
    const router = createRouter();
    await expect(router.route("mget", ["order:{1}", "order:{2}"])).rejects.toThrow(CrossShardCommandError);
  });

  it("rejects unsupported pubsub mode", async () => {
    const router = createRouter();
    await expect(router.route("subscribe", ["updates"])).rejects.toThrow(UnsupportedModeError);
  });

  it("rejects unsupported global commands", async () => {
    const router = createRouter();
    await expect(router.route("scan", ["0"])).rejects.toThrow(UnsupportedCommandError);
  });
});
