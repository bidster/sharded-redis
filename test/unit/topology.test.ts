import { describe, expect, it } from "vitest";
import { RedisTopology } from "../../src/topology.js";
import type { RedisShardConfig, ResolvedRedisShardConfig } from "../../src/types.js";

class SequenceResolver {
  readonly #sequences: string[][];
  #index = 0;

  public constructor(sequences: string[][]) {
    this.#sequences = sequences;
  }

  public async resolveSource(shard: RedisShardConfig): Promise<ResolvedRedisShardConfig[]> {
    if (shard.backend.kind !== "standalone") {
      throw new Error("SequenceResolver only supports standalone shards.");
    }

    const sequence = this.#sequences[this.#index] ?? this.#sequences[this.#sequences.length - 1]!;
    this.#index += 1;
    const port = shard.backend.options.port ?? 6379;

    return sequence.map((host) => ({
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
    })).sort((left, right) => left.id.localeCompare(right.id));
  }
}

function createExpandedTopology(resolver: SequenceResolver): RedisTopology {
  return new RedisTopology(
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
}

describe("RedisTopology", () => {
  it("expands one standalone dns-all source into multiple logical shards", async () => {
    const topology = createExpandedTopology(new SequenceResolver([["10.0.0.2", "10.0.0.1"]]));

    const shards = await topology.shards();

    expect(shards.map((shard) => shard.id)).toEqual([
      "alpha@10.0.0.1:6379",
      "alpha@10.0.0.2:6379"
    ]);
  });

  it("keeps stable shard ids when one ip changes", async () => {
    const topology = createExpandedTopology(new SequenceResolver([
      ["10.0.0.1", "10.0.0.2", "10.0.0.3"],
      ["10.0.0.1", "10.0.0.3", "10.0.0.4"]
    ]));

    await topology.initialize();
    const refresh = await topology.refreshByShardId("alpha@10.0.0.1:6379");

    expect(refresh.retainedShardIds).toEqual([
      "alpha@10.0.0.1:6379",
      "alpha@10.0.0.3:6379"
    ]);
    expect(refresh.removedShardIds).toEqual(["alpha@10.0.0.2:6379"]);
    expect(refresh.addedShardIds).toEqual(["alpha@10.0.0.4:6379"]);
  });

  it("normalizes reordered dns answers into the same effective ordering", async () => {
    const topology = createExpandedTopology(new SequenceResolver([
      ["10.0.0.2", "10.0.0.1"],
      ["10.0.0.1", "10.0.0.2"]
    ]));

    const first = await topology.shards();
    const refresh = await topology.refreshByShardId("alpha@10.0.0.1:6379");

    expect(first.map((shard) => shard.id)).toEqual(refresh.currentShards.map((shard) => shard.id));
    expect(refresh.addedShardIds).toEqual([]);
    expect(refresh.removedShardIds).toEqual([]);
  });
});
