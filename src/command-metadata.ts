import { CrossShardCommandError, UnsupportedCommandError } from "./errors.js";
import type { RedisArgument, RedisArguments } from "./types.js";

type KeyExtractor = (args: RedisArguments) => string[];

export interface CommandRoutingRule {
  readonly kind: "single" | "multi" | "keyless" | "unsupported";
  readonly extractKeys?: KeyExtractor;
}

const firstKey: KeyExtractor = (args) => [asKey(args[0], 0)];
const allArgsAsKeys: KeyExtractor = (args) => args.map((value, index) => asKey(value, index));
const oddKeys: KeyExtractor = (args) => {
  if (args.length === 0 || args.length % 2 !== 0) {
    throw new UnsupportedCommandError("mset", "MSET-style commands require an even number of arguments.");
  }

  const keys: string[] = [];
  for (let index = 0; index < args.length; index += 2) {
    keys.push(asKey(args[index], index));
  }
  return keys;
};

const renameKeys: KeyExtractor = (args) => {
  if (args.length < 2) {
    throw new UnsupportedCommandError("rename", "RENAME requires source and destination keys.");
  }

  return [asKey(args[0], 0), asKey(args[1], 1)];
};

const evalKeys: KeyExtractor = (args) => {
  if (args.length < 2) {
    throw new UnsupportedCommandError("eval", "EVAL requires a script and numkeys.");
  }

  const keyCount = toInteger(args[1], 1);
  const keys: string[] = [];
  for (let index = 0; index < keyCount; index += 1) {
    keys.push(asKey(args[2 + index], 2 + index));
  }
  return keys;
};

const keylessCommands = new Set([
  "ping",
  "echo",
  "quit",
  "disconnect",
  "connect"
]);

const singleKeyCommands = new Set([
  "append",
  "decr",
  "decrby",
  "dump",
  "expire",
  "expireat",
  "get",
  "getdel",
  "getset",
  "hdel",
  "hexists",
  "hget",
  "hgetall",
  "hincrby",
  "hincrbyfloat",
  "hkeys",
  "hlen",
  "hmget",
  "hset",
  "hstrlen",
  "hvals",
  "incr",
  "incrby",
  "incrbyfloat",
  "lindex",
  "llen",
  "lpop",
  "lpush",
  "lrange",
  "lrem",
  "lset",
  "ltrim",
  "persist",
  "pexpire",
  "pexpireat",
  "pttl",
  "restore",
  "rpop",
  "rpush",
  "sadd",
  "scard",
  "set",
  "setex",
  "setnx",
  "smembers",
  "spop",
  "srem",
  "strlen",
  "touch",
  "ttl",
  "type",
  "unlink",
  "zadd",
  "zcard",
  "zrange",
  "zrem",
  "zscore"
]);

const multiKeyCommands = new Map<string, KeyExtractor>([
  ["del", allArgsAsKeys],
  ["exists", allArgsAsKeys],
  ["mget", allArgsAsKeys],
  ["mset", oddKeys],
  ["msetnx", oddKeys],
  ["rename", renameKeys],
  ["renamenx", renameKeys],
  ["eval", evalKeys]
]);

const unsupportedCommands = new Set([
  "subscribe",
  "psubscribe",
  "unsubscribe",
  "punsubscribe",
  "monitor",
  "scan",
  "sscan",
  "hscan",
  "zscan",
  "dbsize",
  "flushall",
  "flushdb",
  "keys"
]);

export function resolveCommandRoutingRule(commandName: string): CommandRoutingRule {
  const normalizedCommand = commandName.toLowerCase();

  if (unsupportedCommands.has(normalizedCommand)) {
    return { kind: "unsupported" };
  }

  if (keylessCommands.has(normalizedCommand)) {
    return { kind: "keyless" };
  }

  const multiKeyExtractor = multiKeyCommands.get(normalizedCommand);
  if (multiKeyExtractor) {
    return { kind: "multi", extractKeys: multiKeyExtractor };
  }

  if (singleKeyCommands.has(normalizedCommand)) {
    return { kind: "single", extractKeys: firstKey };
  }

  return { kind: "unsupported" };
}

export function assertSingleShard(commandName: string, shardIds: ReadonlySet<string>): string | undefined {
  if (shardIds.size === 0) {
    return undefined;
  }

  if (shardIds.size > 1) {
    throw new CrossShardCommandError(commandName, [...shardIds]);
  }

  return shardIds.values().next().value;
}

function asKey(value: RedisArgument | undefined, index: number): string {
  if (typeof value === "string") {
    return value;
  }

  if (typeof value === "number") {
    return String(value);
  }

  if (Buffer.isBuffer(value)) {
    return value.toString("utf8");
  }

  throw new UnsupportedCommandError(
    "command",
    `Argument at position ${index} cannot be used as a Redis key.`
  );
}

function toInteger(value: RedisArgument | undefined, index: number): number {
  const parsed = Number(asKey(value, index));
  if (!Number.isInteger(parsed) || parsed < 0) {
    throw new UnsupportedCommandError("eval", `Argument at position ${index} must be a non-negative integer.`);
  }

  return parsed;
}
