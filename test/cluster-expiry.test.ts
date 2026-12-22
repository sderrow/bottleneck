import { expect } from "vitest";
import type Bottleneck from "../src/Bottleneck";
import { crashWithWeight, limiterKeys, redisStore, runCommand } from "./helpers/store";
import { deferred, enqueued, test, waitForState } from "./helpers/test-api";

test("Group keys survive a long job, then expire and leave the Group", async ({ makeGroup }) => {
  const group = makeGroup({
    datastore: process.env.DATASTORE,
    timeout: 500,
    heartbeatInterval: 5000,
  });
  const limiter = group.key("busy");
  const [settings] = limiterKeys(limiter);
  const gate = deferred();
  const job = limiter.schedule(() => gate.signal);
  await enqueued(limiter);
  const start = Date.now();
  await waitForState(async () => {
    expect(Date.now() - start).toBeGreaterThan(group.timeout);
    expect(await runCommand(limiter, "hget", [settings, "running"])).toBe("1");
  });
  gate.release();
  await job;
  await waitForState(() => expect(group.keys()).toEqual([]));
  expect(await runCommand(limiter, "exists", limiterKeys(limiter))).toBe(0);
});

for (const weight of [1, 2]) {
  test(`A queued Group job of weight ${weight} recovers when an orphan holds one of ${weight} slots`, async ({
    makeGroup,
    makeLimiter,
  }) => {
    const group = makeGroup({
      datastore: process.env.DATASTORE,
      maxConcurrent: weight,
      timeout: 1000,
      heartbeatInterval: 50,
    });
    const waiter = group.key("orphan");
    await waiter.ready();
    await crashWithWeight(makeLimiter({ id: waiter.id }), waiter, 1);
    const job = waiter.schedule({ weight }, async () => "recovered");
    await enqueued(waiter);
    expect(waiter.queued()).toBe(1);
    // Nothing else touches this key. The queue must survive the TTL reset and
    // retry against fresh settings without an external wakeup.
    await expect(job).resolves.toBe("recovered");
  });
}

async function expectRenewal(limiter: Bottleneck) {
  const [settings] = limiterKeys(limiter);
  await runCommand(limiter, "pexpire", [settings, "10000"]);
  await waitForState(async () => {
    expect(await runCommand(limiter, "pttl", [settings])).toBeGreaterThan(10000);
  });
}

test("A queue waiting for reservoir capacity still renews its key", async ({ makeLimiter }) => {
  const waiter = makeLimiter({ reservoir: 0, timeout: 60000, heartbeatInterval: 20 });
  const job = waiter.schedule(async () => {});
  await enqueued(waiter);
  try {
    expect(waiter.queued()).toBe(1);
    await expectRenewal(waiter);
  } finally {
    await waiter.incrementReservoir(1);
    await job;
  }
});

test("A live owner still protects its slot when a peer crashes", async ({ makeLimiter }) => {
  const live = makeLimiter({
    id: "live-owner",
    maxConcurrent: 2,
    timeout: 60000,
    heartbeatInterval: 20,
  });
  await live.ready();
  await crashWithWeight(makeLimiter({ id: live.id }), live, 1);
  const gate = deferred();
  const job = live.schedule(() => gate.signal);
  await enqueued(live);
  try {
    expect(await live.running()).toBe(2);
    await expectRenewal(live);
  } finally {
    gate.release();
    await job;
  }
});

for (const { maxConcurrent, balance, weight } of [
  { maxConcurrent: null, balance: 0, weight: 1 },
  { maxConcurrent: 1, balance: 0, weight: 1 },
  { maxConcurrent: 2, balance: 1, weight: 2 },
]) {
  test(`An orphan cannot reset a reservoir of ${balance} for weight ${weight} with maxConcurrent ${maxConcurrent}`, async ({
    makeLimiter,
  }) => {
    const waiter = makeLimiter({
      id: "orphan-quota",
      maxConcurrent,
      timeout: 60000,
      heartbeatInterval: 20,
      reservoir: balance + 1,
      reservoirRefreshAmount: 100,
      reservoirRefreshInterval: 3600000,
    });
    await waiter.ready();
    const { index } = await crashWithWeight(makeLimiter({ id: waiter.id }), waiter, 1);
    const job = waiter.schedule({ weight }, async () => {});
    await enqueued(waiter);
    try {
      expect(waiter.queued()).toBe(1);
      await expectRenewal(waiter);
      expect(await waiter.currentReservoir()).toBe(balance);
    } finally {
      await redisStore(waiter).__free__(index, 1);
      await waiter.incrementReservoir(weight - balance);
      await job;
    }
  });
}
