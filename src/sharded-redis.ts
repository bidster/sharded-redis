import { EventEmitter } from "node:events";
import { RedisBackendPool } from "./backend-pool.js";
import { RoutedPipeline } from "./pipeline.js";
import { RedisCommandRouter } from "./router.js";
import { RedisTopology } from "./topology.js";
import type {
  RedisArguments,
  ShardedRedisEvents,
  ShardedRedisOptions
} from "./types.js";

const CLIENT_METHOD_NAMES = new Set([
  "call",
  "connect",
  "disconnect",
  "duplicate",
  "multi",
  "pipeline",
  "quit",
  "status"
]);

export class ShardedRedis extends EventEmitter {
  readonly #options: ShardedRedisOptions;
  readonly #topology: RedisTopology;
  readonly #router: RedisCommandRouter;
  readonly #pool: RedisBackendPool;

  public constructor(options: ShardedRedisOptions) {
    super();
    this.#options = options;
    this.#topology = new RedisTopology(options.shards);
    this.#router = new RedisCommandRouter(this.#topology, options.keyPrefix);
    this.#pool = new RedisBackendPool(
      options.backendFactory
        ? {
            topology: this.#topology,
            factory: options.backendFactory,
            emitEvent: this.emitTyped.bind(this)
          }
        : {
            topology: this.#topology,
            emitEvent: this.emitTyped.bind(this)
          }
    );

    if (!options.lazyConnect) {
      queueMicrotask(() => {
        void this.connect().catch((error) => {
          this.emit("error", error);
        });
      });
    }

    return this.createProxy();
  }

  public get status(): string {
    return "ready";
  }

  public async connect(): Promise<this> {
    await this.#pool.connectAll();
    return this;
  }

  public async call(command: string, ...args: RedisArguments): Promise<unknown> {
    const routed = await this.#router.route(command, args);
    if (!routed.shardId) {
      return undefined;
    }

    const client = await this.#pool.getClient(routed.shardId);
    try {
      return await client.call(routed.command, routed.args);
    } catch (error) {
      await this.handleCommandFailure(routed.shardId, error);
      throw error;
    }
  }

  public get(...args: RedisArguments): Promise<unknown> {
    return this.call("get", ...args);
  }

  public set(...args: RedisArguments): Promise<unknown> {
    return this.call("set", ...args);
  }

  public del(...args: RedisArguments): Promise<unknown> {
    return this.call("del", ...args);
  }

  public mget(...args: RedisArguments): Promise<unknown> {
    return this.call("mget", ...args);
  }

  public mset(...args: RedisArguments): Promise<unknown> {
    return this.call("mset", ...args);
  }

  public exists(...args: RedisArguments): Promise<unknown> {
    return this.call("exists", ...args);
  }

  public eval(...args: RedisArguments): Promise<unknown> {
    return this.call("eval", ...args);
  }

  public ping(...args: RedisArguments): Promise<unknown> {
    return this.call("ping", ...args);
  }

  public pipeline(commands?: ReadonlyArray<readonly [string, ...RedisArguments]>): RoutedPipeline {
    return this.createBatch("pipeline", commands);
  }

  public multi(commands?: ReadonlyArray<readonly [string, ...RedisArguments]>): RoutedPipeline {
    return this.createBatch("multi", commands);
  }

  public duplicate(overrides?: Partial<ShardedRedisOptions>): ShardedRedis {
    return new ShardedRedis({
      ...this.#options,
      ...overrides,
      shards: overrides?.shards ?? this.#options.shards
    });
  }

  public disconnect(reconnect = false): void {
    void this.#pool.disconnectAll();
    if (reconnect) {
      void this.connect();
    }
  }

  public async quit(): Promise<"OK"> {
    await this.#pool.quitAll();
    return "OK";
  }

  private createBatch(
    mode: "pipeline" | "multi",
    commands?: ReadonlyArray<readonly [string, ...RedisArguments]>
  ): RoutedPipeline {
    return new RoutedPipeline(this.#router, this.#pool, mode, commands);
  }

  private createProxy(): this {
    return new Proxy(this, {
      get: (target, property, receiver) => {
        if (typeof property !== "string") {
          return Reflect.get(target, property, receiver);
        }

        if (property === "then") {
          return undefined;
        }

        if (CLIENT_METHOD_NAMES.has(property) || Reflect.has(target, property)) {
          const value = Reflect.get(target, property, target);
          if (typeof value === "function") {
            return value.bind(target);
          }
          return value;
        }

        return (...args: RedisArguments) => target.call(property, ...args);
      }
    });
  }

  private async handleCommandFailure(shardId: string, error: unknown): Promise<void> {
    if (!isRetriableConnectionError(error)) {
      return;
    }

    try {
      await this.#pool.triggerRefresh(shardId);
    } catch (refreshError) {
      this.#options.onTopologyRefreshError?.(asError(refreshError), shardId);
    }
  }

  private emitTyped<K extends keyof ShardedRedisEvents>(event: K, ...args: ShardedRedisEvents[K]): void {
    this.emit(event, ...args);
  }
}

function isRetriableConnectionError(error: unknown): boolean {
  if (!(error instanceof Error)) {
    return false;
  }

  const message = error.message.toLowerCase();
  return (
    message.includes("econnrefused") ||
    message.includes("econnreset") ||
    message.includes("etimedout") ||
    message.includes("connection is closed") ||
    message.includes("getaddrinfo")
  );
}

function asError(value: unknown): Error {
  if (value instanceof Error) {
    return value;
  }

  return new Error(String(value));
}
