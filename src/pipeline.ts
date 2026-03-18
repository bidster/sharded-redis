import type { RedisArguments } from "./types.js";
import { RedisBackendPool } from "./backend-pool.js";
import { RedisCommandRouter } from "./router.js";

type QueuedCommand = readonly [string, ...RedisArguments];

export class RoutedPipeline {
  readonly #router: RedisCommandRouter;
  readonly #pool: RedisBackendPool;
  readonly #mode: "pipeline" | "multi";
  readonly #commands: QueuedCommand[] = [];

  public constructor(
    router: RedisCommandRouter,
    pool: RedisBackendPool,
    mode: "pipeline" | "multi",
    initialCommands?: ReadonlyArray<QueuedCommand>
  ) {
    this.#router = router;
    this.#pool = pool;
    this.#mode = mode;

    if (initialCommands) {
      this.#commands.push(...initialCommands);
    }
  }

  public add(command: string, ...args: RedisArguments): this {
    this.#commands.push([command, ...args]);
    return this;
  }

  public get length(): number {
    return this.#commands.length;
  }

  public async exec(): Promise<Array<[Error | null, unknown]>> {
    if (this.#commands.length === 0) {
      return [];
    }

    const routed = await Promise.all(this.#commands.map(([command, ...args]) => this.#router.route(command, args)));
    const firstShardId = routed[0]?.shardId;
    for (const command of routed) {
      if (command.shardId !== firstShardId) {
        throw new Error(`Cannot execute ${this.#mode} across multiple shards.`);
      }
    }

    if (!firstShardId) {
      return [];
    }

    const client = await this.#pool.getClient(firstShardId);
    const batch = this.#mode === "pipeline" ? client.createPipeline() : client.createMulti();
    for (const command of routed) {
      batch.add(command.command, command.args);
    }
    return batch.exec();
  }
}
