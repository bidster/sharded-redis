import { resolveCommandRoutingRule, assertSingleShard } from "./command-metadata.js";
import { resolveShardIndex } from "./hash.js";
import { UnsupportedCommandError, UnsupportedModeError } from "./errors.js";
import type { RedisArguments } from "./types.js";
import { RedisTopology } from "./topology.js";

export interface RoutedCommand {
  readonly shardId: string | undefined;
  readonly command: string;
  readonly args: RedisArguments;
}

export class RedisCommandRouter {
  readonly #topology: RedisTopology;
  readonly #keyPrefix: string | undefined;

  public constructor(topology: RedisTopology, keyPrefix?: string) {
    this.#topology = topology;
    this.#keyPrefix = keyPrefix;
  }

  public async route(command: string, args: RedisArguments): Promise<RoutedCommand> {
    const normalizedCommand = command.toLowerCase();
    if (normalizedCommand === "subscribe" || normalizedCommand === "psubscribe") {
      throw new UnsupportedModeError(normalizedCommand);
    }

    const rule = resolveCommandRoutingRule(normalizedCommand);
    if (rule.kind === "unsupported") {
      throw new UnsupportedCommandError(normalizedCommand);
    }

    if (rule.kind === "keyless") {
      const firstShard = await this.#topology.shardAt(0);
      return {
        shardId: firstShard.id,
        command: normalizedCommand,
        args
      };
    }

    const keys = rule.extractKeys?.(args) ?? [];
    const shardIds = new Set<string>();
    for (const key of keys) {
      shardIds.add(await this.selectShardId(key));
    }
    const shardId = assertSingleShard(normalizedCommand, shardIds);

    return {
      shardId,
      command: normalizedCommand,
      args
    };
  }

  private async selectShardId(key: string): Promise<string> {
    const prefixedKey = this.#keyPrefix ? `${this.#keyPrefix}${key}` : key;
    const shardCount = await this.#topology.shardCount();
    const index = resolveShardIndex(prefixedKey, shardCount);
    return (await this.#topology.shardAt(index)).id;
  }
}
