import { EventEmitter } from "node:events";
import type {
  RedisArguments,
  RedisBackendClient,
  RedisBackendFactory,
  RedisBatchExecutor,
  ResolvedRedisShardConfig
} from "../../../src/types.js";

class FakeBatchExecutor implements RedisBatchExecutor {
  readonly #commands: Array<readonly [string, RedisArguments]> = [];
  readonly #client: FakeRedisBackendClient;
  readonly #mode: "pipeline" | "multi";

  public constructor(client: FakeRedisBackendClient, mode: "pipeline" | "multi") {
    this.#client = client;
    this.#mode = mode;
  }

  public add(command: string, args: RedisArguments): void {
    this.#commands.push([command, args]);
  }

  public async exec(): Promise<Array<[Error | null, unknown]>> {
    const results: Array<[Error | null, unknown]> = [];
    for (const [command, args] of this.#commands) {
      try {
        const result = await this.#client.call(command, args);
        results.push([null, result]);
      } catch (error) {
        results.push([asError(error), null]);
      }
    }

    this.#client.batchExecutions.push({
      mode: this.#mode,
      commands: [...this.#commands]
    });

    return results;
  }

  public length(): number {
    return this.#commands.length;
  }
}

export class FakeRedisBackendClient extends EventEmitter implements RedisBackendClient {
  public status = "end";
  public connectCalls = 0;
  public readonly calls: Array<{ command: string; args: RedisArguments }> = [];
  public readonly batchExecutions: Array<{
    mode: "pipeline" | "multi";
    commands: Array<readonly [string, RedisArguments]>;
  }> = [];
  public failWith?: Error;

  public async connect(): Promise<void> {
    this.connectCalls += 1;
    this.status = "connect";
    this.emit("connect");
    this.status = "ready";
    this.emit("ready");
  }

  public async call(command: string, args: RedisArguments): Promise<unknown> {
    this.calls.push({ command, args });
    if (this.failWith) {
      throw this.failWith;
    }

    return `${command}:${args.join("|")}`;
  }

  public createPipeline(): RedisBatchExecutor {
    return new FakeBatchExecutor(this, "pipeline");
  }

  public createMulti(): RedisBatchExecutor {
    return new FakeBatchExecutor(this, "multi");
  }

  public disconnect(): void {
    this.status = "end";
  }

  public async quit(): Promise<"OK"> {
    this.status = "end";
    return "OK";
  }
}

export class FakeRedisBackendFactory implements RedisBackendFactory {
  public readonly created: Array<{ config: ResolvedRedisShardConfig; client: FakeRedisBackendClient }> = [];

  public create(config: ResolvedRedisShardConfig): RedisBackendClient {
    const client = new FakeRedisBackendClient();
    this.created.push({ config, client });
    return client;
  }
}

function asError(value: unknown): Error {
  if (value instanceof Error) {
    return value;
  }

  return new Error(String(value));
}
