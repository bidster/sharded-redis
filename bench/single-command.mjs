import { performance } from "node:perf_hooks";
import { ShardedRedis } from "../dist/index.js";

class BenchBackendClient {
  status = "ready";
  #counter = 0;

  on() {
    return this;
  }

  connect() {
    return Promise.resolve();
  }

  call(command, args) {
    this.#counter += 1;
    return Promise.resolve(`${command}:${args.length}:${this.#counter}`);
  }

  createPipeline() {
    return {
      add() {},
      exec() {
        return Promise.resolve([]);
      },
      length() {
        return 0;
      }
    };
  }

  createMulti() {
    return this.createPipeline();
  }

  disconnect() {}

  quit() {
    return Promise.resolve("OK");
  }
}

const backendFactory = {
  create() {
    return new BenchBackendClient();
  }
};

const client = new ShardedRedis({
  lazyConnect: true,
  backendFactory,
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

const iterations = 50_00000;
const started = performance.now();
for (let index = 0; index < iterations; index += 1) {
  await client.get(`bench:{42}:${index}`);
}
const elapsedMs = performance.now() - started;

console.log(JSON.stringify({
  benchmark: "single-command-routing",
  iterations,
  elapsedMs,
  opsPerSecond: Math.round((iterations / elapsedMs) * 1000)
}, null, 2));
