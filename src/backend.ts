import { EventEmitter } from "node:events";
import { Redis, Cluster } from "ioredis";
import type { ChainableCommander } from "ioredis";
import type {
  RedisArgument,
  RedisArguments,
  RedisBackendClient,
  RedisBackendFactory,
  RedisBatchExecutor,
  ResolvedRedisShardConfig
} from "./types.js";

class IoredisBatchExecutor implements RedisBatchExecutor {
  readonly #batch: ChainableCommander;
  #size = 0;

  public constructor(batch: ChainableCommander, commands?: ReadonlyArray<readonly [string, ...RedisArguments]>) {
    this.#batch = batch;

    if (commands) {
      for (const [command, ...args] of commands) {
        this.add(command, args);
      }
    }
  }

  public add(command: string, args: RedisArguments): void {
    const method = Reflect.get(this.#batch, command);
    if (typeof method === "function") {
      Reflect.apply(method, this.#batch, args);
      this.#size += 1;
      return;
    }

    this.#batch.call(command, ...args);
    this.#size += 1;
  }

  public exec(): Promise<Array<[Error | null, unknown]>> {
    return this.#batch.exec() as Promise<Array<[Error | null, unknown]>>;
  }

  public length(): number {
    return this.#size;
  }
}

export class IoredisBackendClient extends EventEmitter implements RedisBackendClient {
  readonly #client: Redis | Cluster;

  public constructor(client: Redis | Cluster) {
    super();
    this.#client = client;
    this.forwardLifecycleEvents();
  }

  public get status(): string {
    return this.#client.status;
  }

  public connect(): Promise<void> {
    return this.#client.connect() as Promise<void>;
  }

  public call(command: string, args: RedisArguments): Promise<unknown> {
    const method = Reflect.get(this.#client, command);
    if (typeof method === "function") {
      return Reflect.apply(method, this.#client, args) as Promise<unknown>;
    }

    return this.#client.call(command, ...(args as RedisArgument[]));
  }

  public createPipeline(commands?: ReadonlyArray<readonly [string, ...RedisArguments]>): RedisBatchExecutor {
    return new IoredisBatchExecutor(this.#client.pipeline(), commands);
  }

  public createMulti(commands?: ReadonlyArray<readonly [string, ...RedisArguments]>): RedisBatchExecutor {
    return new IoredisBatchExecutor(this.#client.multi(), commands);
  }

  public disconnect(reconnect?: boolean): void {
    this.#client.disconnect(reconnect);
  }

  public quit(): Promise<"OK"> {
    return this.#client.quit() as Promise<"OK">;
  }

  private forwardLifecycleEvents(): void {
    const events = ["connect", "ready", "close", "reconnecting", "end", "error"];
    for (const eventName of events) {
      this.#client.on(eventName, (...args: unknown[]) => {
        this.emit(eventName, ...args);
      });
    }
  }
}

export class DefaultRedisBackendFactory implements RedisBackendFactory {
  public create(config: ResolvedRedisShardConfig): RedisBackendClient {
    if (config.backend.kind === "standalone") {
      return new IoredisBackendClient(new Redis(config.backend.options));
    }

    return new IoredisBackendClient(new Cluster(config.backend.nodes, config.backend.options));
  }
}
