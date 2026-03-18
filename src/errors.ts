export class CrossShardCommandError extends Error {
  public readonly command: string;
  public readonly shardIds: readonly string[];

  public constructor(command: string, shardIds: readonly string[]) {
    super(`Command "${command}" spans multiple shards: ${shardIds.join(", ")}`);
    this.name = "CrossShardCommandError";
    this.command = command;
    this.shardIds = shardIds;
  }
}

export class UnsupportedCommandError extends Error {
  public readonly command: string;

  public constructor(command: string, message?: string) {
    super(message ?? `Command "${command}" is not supported by @bidster/sharded-redis.`);
    this.name = "UnsupportedCommandError";
    this.command = command;
  }
}

export class UnsupportedModeError extends Error {
  public readonly mode: string;

  public constructor(mode: string) {
    super(`Mode "${mode}" is not supported by @bidster/sharded-redis v1.`);
    this.name = "UnsupportedModeError";
    this.mode = mode;
  }
}

export class DnsRefreshError extends Error {
  public readonly shardId: string;

  public constructor(shardId: string, cause: Error) {
    super(`Failed to refresh topology for shard "${shardId}": ${cause.message}`);
    this.name = "DnsRefreshError";
    this.shardId = shardId;
    this.cause = cause;
  }
}
