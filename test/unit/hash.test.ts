import { describe, expect, it } from "vitest";
import { computeShardHash, extractHashTag, resolveShardIndex } from "../../src/hash.js";

describe("hash routing", () => {
  it("extracts a redis-style hashtag when braces are present", () => {
    expect(extractHashTag("cart:{42}:items")).toBe("42");
  });

  it("falls back to the whole key when the hashtag is malformed", () => {
    expect(extractHashTag("cart:{}:items")).toBe("cart:{}:items");
    expect(extractHashTag("cart:{42")).toBe("cart:{42");
  });

  it("produces a deterministic shard index for the same hashtag", () => {
    const left = resolveShardIndex("cart:{42}:items", 8);
    const right = resolveShardIndex("cart:{42}:totals", 8);
    expect(left).toBe(right);
    expect(computeShardHash("42")).toBe(computeShardHash("42"));
  });
});
