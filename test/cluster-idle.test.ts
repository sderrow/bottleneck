import { expect, vi } from "vitest";
import sleep from "../src/sleep";
import {
  crashWithWeight,
  limiterKeys,
  redisStore,
  reservoirClock,
  runCommand,
} from "./helpers/store";
import { deferred, enqueued, test, waitForState } from "./helpers/test-api";

test("Idle standalone and Group limiters send no commands, even across reservoir boundaries", async ({
  makeLimiter,
  makeGroup,
}) => {
  const options = {
    heartbeatInterval: 10,
    trackDoneStatus: true,
    reservoir: 1,
    reservoirRefreshInterval: 30,
    reservoirRefreshAmount: 1,
  };
  const group = makeGroup({ ...options, datastore: process.env.DATASTORE });
  const limiters = [makeLimiter(options), group.key("idle")];
  await Promise.all(limiters.map((limiter) => limiter.schedule(async () => 1)));
  const spies = limiters.flatMap((limiter) => {
    const { connection } = redisStore(limiter);
    return [
      vi.spyOn(connection, "__runCommand__"),
      vi.spyOn(connection, "__runScript__"),
      vi.spyOn(connection.client, "publish"),
    ];
  });
  await sleep(100);
  for (const spy of spies) expect(spy).not.toHaveBeenCalled();
  for (const limiter of limiters) expect(await limiter.currentReservoir()).toBe(1);
});

test("Waking an evicted client respects shared concurrency, minTime and queue priorities", async ({
  makeLimiter,
  harness: h,
}) => {
  const options = { id: "wake", maxConcurrent: 1, minTime: 30, heartbeatInterval: 10 };
  const holder = makeLimiter(options);
  const waiter = makeLimiter(options);
  await Promise.all([holder.ready(), waiter.ready()]);
  const [settings, , , , , , , seen] = limiterKeys(waiter);
  // Another client's tick prunes the idle waiter.
  const client = redisStore(waiter).clientId;
  await runCommand(holder, "zadd", [seen, "0", client]);
  const gate = deferred();
  const first = holder.schedule(h.deferredPromise, gate.signal, null, "holder");
  await enqueued(holder);
  expect(await runCommand(holder, "zscore", [seen, client])).toBeNull();
  const earliest = Number(await runCommand(holder, "hget", [settings, "nextRequest"]));
  // Assert the Redis dispatch deadlines directly. Node's timer and Date.now()
  // can disagree at a millisecond boundary when the job body starts.
  const { connection } = redisStore(waiter);
  const run = connection.__runScript__.bind(connection);
  const grants: number[] = [];
  connection.__runScript__ = async (name, id, args) => {
    const result = await run(name, id, args);
    if (name === "register" && Array.isArray(result) && result[0]) {
      grants.push(Number(args[0]) + Number(result[1]));
    }
    return result;
  };
  const low = waiter.schedule({ priority: 9 }, h.promise, null, "low");
  const high = waiter.schedule({ priority: 0 }, h.promise, null, "high");
  await enqueued(waiter);
  expect(waiter.queued()).toBe(2);
  expect(await holder.running()).toBe(1);
  gate.release();
  await Promise.all([first, high, low]);
  expect(grants).toHaveLength(2);
  expect(grants[0]).toBeGreaterThanOrEqual(earliest);
  expect(grants[1]).toBeGreaterThanOrEqual(Number(grants[0]) + options.minTime);
  expect(h.log).toHaveCallOrder([["holder"], ["high"], ["low"]]);
});

test("A refill discovered by one heartbeat wakes a different client", async ({ makeLimiter }) => {
  const options = {
    id: "remote-refill",
    reservoir: 0,
    reservoirRefreshInterval: 60000,
    reservoirRefreshAmount: 1,
  };
  const observer = makeLimiter({ ...options, heartbeatWhenIdle: true, heartbeatInterval: 15 });
  const waiter = makeLimiter({ ...options, heartbeatInterval: 60000 });
  await Promise.all([observer.ready(), waiter.ready()]);
  const job = waiter.schedule(async () => "ran");
  await enqueued(waiter);
  expect(waiter.queued()).toBe(1);
  // Only the observer can discover this boundary. The waiter needs pub/sub.
  await runCommand(observer, "hset", [
    limiterKeys(observer)[0],
    "lastReservoirRefresh",
    String(Date.now() - options.reservoirRefreshInterval),
  ]);
  await expect(job).resolves.toBe("ran");
  expect(await observer.currentReservoir()).toBe(0);
});

test("A queued survivor reclaims an expired job from a crashed client", async ({ makeLimiter }) => {
  const options = { id: "crash", maxConcurrent: 1, heartbeatInterval: 15 };
  const owner = makeLimiter(options);
  const survivor = makeLimiter(options);
  await Promise.all([owner.ready(), survivor.ready()]);
  const { index, clientId } = await crashWithWeight(owner, survivor, 1, 60000);
  const [, , expirations, , , , , seen] = limiterKeys(survivor);
  const job = survivor.schedule(async () => "recovered");
  await enqueued(survivor);
  expect(survivor.queued()).toBe(1);
  expect(await survivor.running()).toBe(1);
  await runCommand(survivor, "zadd", [expirations, "0", index]);
  await expect(job).resolves.toBe("recovered");
  expect(await survivor.done()).toBe(2);
  expect(await runCommand(survivor, "zscore", [seen, clientId])).toBeNull();
});

test("An overdue refresh does not credit the increases it overwrote while idle", async ({
  makeLimiter,
}) => {
  const limiter = makeLimiter({
    reservoir: 100,
    reservoirRefreshInterval: 1000,
    reservoirRefreshAmount: 100,
    reservoirIncreaseInterval: 100,
    reservoirIncreaseAmount: 10,
  });
  const clock = await reservoirClock(limiter);
  clock.elapsed = 3600000;
  // Only the increase that lands on the same boundary as the last refresh counts.
  expect(await limiter.currentReservoir()).toBe(110);
});

test("An overdue refresh does not overwrite a change made after idling", async ({
  makeLimiter,
}) => {
  const options = { reservoir: 4, reservoirRefreshInterval: 1000, reservoirRefreshAmount: 4 };
  const incremented = makeLimiter({ ...options, id: "incremented" });
  const updated = makeLimiter({ ...options, id: "updated" });
  const clocks = await Promise.all([reservoirClock(incremented), reservoirClock(updated)]);
  for (const clock of clocks) clock.elapsed = 5000;
  expect(await incremented.incrementReservoir(5)).toBe(9);
  await updated.updateSettings({ reservoir: 1 });
  expect(await updated.currentReservoir()).toBe(1);
});

test("A client rejoining after idling preserves a peer's minTime reservation", async ({
  makeLimiter,
}) => {
  const options = { id: "reserve", minTime: 60000, timeout: 10000 };
  const peer = makeLimiter(options);
  const client = makeLimiter(options);
  await Promise.all([peer.ready(), client.ready()]);
  const start = Date.now();
  await peer.schedule(async () => {});
  // Another client's tick prunes the idle one.
  const [settings, , , , , , , seen] = limiterKeys(client);
  const { clientId } = redisStore(client);
  await runCommand(peer, "zadd", [seen, "0", clientId]);
  await peer.running();
  expect(await runCommand(peer, "zscore", [seen, clientId])).toBeNull();
  expect(await client.check()).toBe(false);
  const ttl = await runCommand(client, "pttl", [settings]);
  expect(ttl).toBeGreaterThanOrEqual(options.minTime - (Date.now() - start));
});

test("heartbeatWhenIdle keeps an idle limiter polling, an orphaned-jobs listener does not", async ({
  makeLimiter,
}) => {
  const polling = makeLimiter({ heartbeatInterval: 10, heartbeatWhenIdle: true });
  const quiet = makeLimiter({ heartbeatInterval: 10 });
  quiet.on("orphaned-jobs", () => {});
  await Promise.all([polling.ready(), quiet.ready()]);
  const polled = vi.spyOn(redisStore(polling), "runScript");
  const silent = vi.spyOn(redisStore(quiet), "runScript");
  await waitForState(() => {
    const beats = polled.mock.calls.filter(([name]) => name === "heartbeat");
    expect(beats.length).toBeGreaterThanOrEqual(5);
  });
  expect(silent).not.toHaveBeenCalled();
});

test("A limiter that reported orphaned jobs polls until it has reported them freed", async ({
  makeLimiter,
}) => {
  const options = { id: "report", heartbeatInterval: 15 };
  const owner = makeLimiter(options);
  const limiter = makeLimiter(options);
  await Promise.all([owner.ready(), limiter.ready()]);
  const { index } = await crashWithWeight(owner, limiter, 3, 60000);
  const reports: number[] = [];
  const reported = deferred();
  limiter.on("orphaned-jobs", ({ running }) => {
    reports.push(running);
    reported.release();
  });
  // Only a limiter with jobs looks for orphans.
  await limiter.schedule(() => reported.signal);
  expect(reports[0]).toBe(3);
  await runCommand(limiter, "zadd", [limiterKeys(limiter)[2], "0", index]);
  await waitForState(() => expect(reports.at(-1)).toBe(0));
});

for (const [kind, refill] of Object.entries({
  refresh: { reservoirRefreshInterval: 100, reservoirRefreshAmount: 1 },
  increase: { reservoirIncreaseInterval: 100, reservoirIncreaseAmount: 1 },
})) {
  test(`A queue wakes for each reservoir ${kind} without a heartbeat or a peer`, async ({
    makeLimiter,
  }) => {
    const limiter = makeLimiter({ reservoir: 0, heartbeatInterval: 60000, ...refill });
    const jobs = [1, 2, 3].map((n) => limiter.schedule(async () => n));
    await expect(Promise.all(jobs)).resolves.toEqual([1, 2, 3]);
  });
}

test("Unchanged heartbeats stay silent and a missed wakeup recovers locally", async ({
  makeLimiter,
}) => {
  const waiter = makeLimiter({ reservoir: 0, heartbeatInterval: 15 });
  await waiter.ready();
  const store = redisStore(waiter);
  const messages = vi.spyOn(store, "onMessage");
  const calls = vi.spyOn(store, "runScript");
  const waiting = waiter.schedule(async () => "ran");
  await enqueued(waiter);
  await waitForState(() => {
    expect(calls.mock.calls.filter(([name]) => name === "heartbeat").length).toBeGreaterThanOrEqual(
      3,
    );
  });
  // A marker on the same channel follows all the previous heartbeat messages.
  const marker = deferred();
  waiter.once("message", marker.release);
  await waiter.publish("marker");
  await marker.signal;
  expect(messages.mock.calls.map(([, data]) => data)).toEqual(["message:marker"]);
  // Simulate missing the publish for an external reservoir change.
  await runCommand(waiter, "hset", [limiterKeys(waiter)[0], "reservoir", "1"]);
  await expect(waiting).resolves.toBe("ran");
});

test("A queue doesn't overtake a running job when the Redis keys go missing", async ({
  makeLimiter,
}) => {
  const limiter = makeLimiter({ maxConcurrent: 1, timeout: 60000, heartbeatInterval: 15 });
  const gate = deferred();
  const started = deferred();
  const running = limiter.schedule(() => {
    started.release();
    return gate.signal;
  });
  const queued = limiter.schedule(async () => "ran");
  await Promise.all([started.signal, enqueued(limiter)]);
  expect(limiter.counts()).toMatchObject({ QUEUED: 1, EXECUTING: 1 });
  const calls = vi.spyOn(redisStore(limiter), "runScript");
  await runCommand(limiter, "del", limiterKeys(limiter));
  await waitForState(() => {
    const beats = calls.mock.calls.filter(([name]) => name === "heartbeat");
    expect(beats.length).toBeGreaterThanOrEqual(3);
  });
  expect(limiter.counts()).toMatchObject({ QUEUED: 1, EXECUTING: 1 });
  // Finishing the job recreates the keys, and the queue moves on.
  gate.release();
  await running;
  await expect(queued).resolves.toBe("ran");
});
