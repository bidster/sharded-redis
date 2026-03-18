# `@bidster/sharded-redis`

High-performance Redis client for Node.js with client-side key sharding across multiple `standalone` and `cluster` backends, built on top of [`ioredis`](https://github.com/redis/ioredis).

## What v1 supports

- Static shard topology with optional DNS-based endpoint re-resolution
- `standalone + dns.all = true` expansion into multiple logical shards, one per resolved IP
- Mixed shard sets where each shard is either `standalone` or `cluster`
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
    },
    {
      id: "orders",
      backend: {
        kind: "cluster",
        nodes: [
          { host: "10.0.0.10", port: 7000 },
          { host: "10.0.0.11", port: 7000 }
        ]
      }
    }
  ]
});

await redis.set("cart:{42}:state", "open");
await redis.set("cart:{42}:total", "1999");

const values = await redis.mget("cart:{42}:state", "cart:{42}:total");
console.log(values);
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

The automated integration test suite covers the standalone topology and uses `testcontainers` to start Redis on demand. A local container runtime such as Docker must be running.

```bash
npm run test:integration
```

## Notes on compatibility

This package is designed as a practical drop-in replacement for core `ioredis` usage patterns, not as a byte-for-byte clone of every advanced API surface. The implementation keeps overhead low by routing commands directly to a long-lived `ioredis` client per shard and by rejecting unsupported cross-shard behavior early.
