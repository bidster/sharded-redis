# `@bidster/sharded-redis`

High-performance Redis client for Node.js with client-side key sharding across multiple `standalone` Redis backends, built on top of [`ioredis`](https://github.com/redis/ioredis).

## What v1 supports

- Static shard topology with optional DNS-based endpoint re-resolution
- `standalone + dns.all = true` expansion into multiple logical shards, one per resolved IP
- Redis-style hashtag routing: keys with the same `{tag}` are pinned to the same shard
- Promise-based command API for common key/value and collection commands
- `pipeline()` and `multi()` when every queued command resolves to the same shard
- Familiar `ioredis` ergonomics for core command execution

## What v1 does not support

- Pub/Sub and subscriber mode
- `monitor`
- Global fan-out commands such as `scan`, `keys`, `flushall`, `flushdb`, `dbsize`
- Transparent cross-shard transactions or multi-key fan-out

When a command spans multiple shards, the client throws a `CrossShardCommandError` before anything is sent to Redis.

## Install

```bash
npm install @bidster/sharded-redis ioredis
```

The package publishes both ESM and CommonJS entry points. Use `import` in ESM projects and `require(...)` in CommonJS projects.

## Quick start

```ts
import { ShardedRedis } from "@bidster/sharded-redis";

const redis = new ShardedRedis({
  shards: [
    {
      id: "users",
      backend: {
        kind: "standalone",
        options: {
          host: "127.0.0.1",
          port: 6379
        }
      }
    }
  ]
});

await redis.set("cart:{42}:state", "open");
await redis.set("cart:{42}:total", "1999");

const values = await redis.mget("cart:{42}:state", "cart:{42}:total");
console.log(values);
```

CommonJS:

```js
const { ShardedRedis } = require("@bidster/sharded-redis");
```

## Configuration

```ts
import type { ShardedRedisOptions } from "@bidster/sharded-redis";

const options: ShardedRedisOptions = {
  lazyConnect: true,
  keyPrefix: "prod:",
  shards: [
    {
      id: "primary",
      backend: {
        kind: "standalone",
        options: {
          host: "cache.internal",
          port: 6379
        }
      },
      dns: {
        family: 4
      }
    }
  ]
};
```

`dns` is optional. When configured, the client re-resolves the backend hostname after connection-like failures and applies the refreshed endpoint to subsequent operations.

When `dns.all = true` is used on a `standalone` shard, every resolved IP becomes its own logical shard. Logical shard ids are address-based, so unchanged IPs keep stable identities across DNS refreshes while added and removed IPs are handled independently.

### Option reference

#### `ShardedRedisOptions`

- `shards`: required list of source shards. At least one shard must be configured, and every shard `id` must be unique.
- `keyPrefix`: optional prefix applied before shard selection, matching the usual `ioredis` `keyPrefix` routing semantics. Keys with the same final prefixed value still co-locate on the same shard.
- `lazyConnect`: when `true`, backend connections are created only on the first operation or an explicit `connect()`. By default the client starts connecting on the next microtask after construction.
- `name`: currently accepted by the public type for compatibility, but the v1 implementation does not read or forward it anywhere.
- `onTopologyRefreshError`: callback invoked when a retry-triggered DNS/topology refresh fails. Receives the refresh error and the shard id that triggered the refresh attempt.
- `backendFactory`: advanced override for backend client creation. Use it to plug in custom `RedisBackendClient` implementations for tests, instrumentation, or alternative transports.

#### `RedisShardConfig`

- `id`: required stable shard identifier. This is the configured source id; when `dns.all = true`, effective logical shard ids are derived from it as `<id>@<ip>:<port>`.
- `backend`: required backend definition. The only supported kind is `standalone`.
- `dns`: optional DNS refresh policy applied to this shard.

#### `standalone` backend

- `backend.kind`: must be `"standalone"`.
- `backend.options`: standard [`RedisOptions`](https://redis.github.io/ioredis/interfaces/RedisOptions.html) passed through to `new Redis(...)`. `host` and `port` are also the values used as the DNS resolution target when `dns` is enabled.

#### `RedisDnsDiscoveryOptions`

- `family`: optional address family forwarded to Node.js DNS lookup. Use `4` to force IPv4 or `6` to force IPv6.
- `hints`: optional Node.js DNS lookup hints forwarded as-is to `dns.lookup(...)`.
- `all`: when `true`, the client resolves all addresses and expands them into separate logical shards.

## Routing rules

- Single-key commands route by the key or its `{tag}`
- Multi-key commands require every key to resolve to the same shard
- Keyless commands such as `PING` route to the first effective shard
- Unsupported commands fail fast

## Batches

```ts
const pipeline = redis.pipeline();
pipeline.add("set", "user:{7}:profile", JSON.stringify({ id: 7 }));
pipeline.add("get", "user:{7}:profile");

const replies = await pipeline.exec();
```

`pipeline()` and `multi()` only work when all queued commands stay on a single shard.

## Development

```bash
npm install
npm run typecheck
npm test
npm run build
```

The automated integration test suite currently covers only the standalone topology. It uses `testcontainers` to start Redis on demand, so a local container runtime such as Docker or Podman must be available. If no supported runtime is reachable, the integration suite is reported as skipped.

```bash
npm run test:integration
```

## Notes on compatibility

This package is designed as a practical drop-in replacement for core `ioredis` usage patterns, not as a byte-for-byte clone of every advanced API surface. The implementation keeps overhead low by routing commands directly to a long-lived `ioredis` client per shard and by rejecting unsupported cross-shard behavior early.
