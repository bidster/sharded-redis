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
  it("routes single-key commands by hashtag", () => {
    const router = createRouter();
    const left = router.route("get", ["order:{42}:state"]);
    const right = router.route("set", ["order:{42}:lock", "1"]);
    expect(left.shardId).toBe(right.shardId);
  });

  it("rejects multi-key commands that span multiple shards", () => {
    const router = createRouter();
    expect(() => router.route("mget", ["order:{1}", "order:{2}"])).toThrow(CrossShardCommandError);
  });

  it("rejects unsupported pubsub mode", () => {
    const router = createRouter();
    expect(() => router.route("subscribe", ["updates"])).toThrow(UnsupportedModeError);
  });

  it("rejects unsupported global commands", () => {
    const router = createRouter();
    expect(() => router.route("scan", ["0"])).toThrow(UnsupportedCommandError);
  });
});
