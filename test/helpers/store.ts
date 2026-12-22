import { expect } from "vitest";
import type BottleneckBase from "../../src/Bottleneck";
import type RedisDatastore from "../../src/cluster/RedisDatastore";
import type LocalDatastore from "../../src/LocalDatastore";
import * as Scripts from "../../src/cluster/Scripts";

/** The limiter's datastore, narrowed to the Redis implementation. */
export function redisStore(limiter: BottleneckBase): RedisDatastore {
  const store = limiter._store;
  if (!("originalId" in store)) throw new Error("Expected a Redis-backed limiter");
  return store;
}

/** The limiter's datastore, narrowed to the local implementation. */
export function localStore(limiter: BottleneckBase): LocalDatastore {
  const store = limiter._store;
  if ("originalId" in store) throw new Error("Expected a local limiter");
  return store;
}

type LimiterKeys = [
  settings: string,
  jobWeights: string,
  jobExpirations: string,
  jobClients: string,
  clientRunning: string,
  clientNumQueued: string,
  clientLastRegistered: string,
  clientLastSeen: string,
];

/** The limiter's Redis keys, in `Scripts.allKeys` order. */
export function limiterKeys(limiter: BottleneckBase): LimiterKeys {
  const keys = Scripts.allKeys(redisStore(limiter).originalId);
  if (keys.length !== 8) throw new Error(`Expected 8 limiter keys, got ${keys.length}`);
  return keys as LimiterKeys;
}

/** Reply shapes (after normalizeReply) for the commands tests read. */
type Replies = {
  exists: number;
  hget: string | null;
  hgetall: Record<string, string>;
  hkeys: string[];
  hlen: number;
  hmget: (string | null)[];
  hvals: string[];
  ttl: number;
  pttl: number;
  zcard: number;
  zrange: string[];
  zscore: string | null;
};

/** Run a raw Redis command on the limiter's connection. */
export function runCommand<C extends string>(
  limiter: BottleneckBase,
  command: C,
  args: string[],
): Promise<C extends keyof Replies ? Replies[C] : unknown> {
  return redisStore(limiter).connection.__runCommand__([command, ...args]) as Promise<
    C extends keyof Replies ? Replies[C] : unknown
  >;
}

/** Drive reservoir intervals through the scripts' input clock, independent of network timing. */
export async function reservoirClock(first: BottleneckBase, ...peers: BottleneckBase[]) {
  const limiters = [first, ...peers];
  await Promise.all(limiters.map((limiter) => limiter.ready()));
  const start = Date.now();
  await runCommand(first, "hset", [
    limiterKeys(first)[0],
    "lastReservoirRefresh",
    String(start),
    "lastReservoirIncrease",
    String(start),
  ]);
  const clock = { elapsed: 0 };
  for (const limiter of limiters) {
    const { connection } = redisStore(limiter);
    const run = connection.__runScript__.bind(connection);
    connection.__runScript__ = (name, id, args) =>
      run(name, id, [start + clock.elapsed, ...args.slice(1)]);
  }
  return clock;
}

/** Leave a job registered with no local completion timer and mark its owner unresponsive. */
export async function crashWithWeight(
  owner: BottleneckBase,
  peer: BottleneckBase,
  weight: number,
  expiration: number | null = null,
) {
  const store = redisStore(owner);
  const index = "orphan";
  await store.__submit__(0, weight);
  expect((await store.__register__(index, weight, expiration)).success).toBe(true);
  await owner.disconnect(false);
  await runCommand(peer, "zadd", [limiterKeys(peer)[7], "0", store.clientId]);
  return { index, clientId: store.clientId };
}
