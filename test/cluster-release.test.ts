import { expect } from "vitest";
import type Bottleneck from "../src/Bottleneck";
import { limiterKeys, redisStore, runCommand } from "./helpers/store";
import { deferred, enqueued, test, waitForState } from "./helpers/test-api";

function loseFirstScript(
  limiter: Bottleneck,
  target: "free" | "register",
  lost: "request" | "reply",
) {
  const { connection } = redisStore(limiter);
  const run = connection.__runScript__.bind(connection);
  const failure = new Error(`lost ${target} ${lost}`);
  const errors: unknown[] = [];
  limiter.on("error", (error) => errors.push(error));
  const retried = deferred();
  let first = true;
  connection.__runScript__ = async (name, id, args) => {
    if (name !== target) return run(name, id, args);
    if (first) {
      first = false;
      if (lost === "reply") await run(name, id, args);
      throw failure;
    }
    connection.__runScript__ = run;
    const result = await run(name, id, args);
    retried.release();
    return result;
  };
  return { failure, errors, retried: retried.signal };
}

for (const { lost, queued } of [
  { lost: "request", queued: true },
  { lost: "request", queued: false },
  { lost: "reply", queued: false },
] as const) {
  test(`A lost free ${lost} is retried ${queued ? "with a waiting job" : "while idle"} without double counting`, async ({
    makeLimiter,
  }) => {
    const limiter = makeLimiter(
      { maxConcurrent: 1, timeout: 60000, heartbeatInterval: 20, reservoir: 2 },
      { expectErrors: true },
    );
    const gate = deferred();
    const first = limiter.schedule(() => gate.signal);
    const next = queued ? limiter.schedule(async () => "recovered") : undefined;
    await enqueued(limiter);
    expect(limiter.queued()).toBe(queued ? 1 : 0);

    const { failure, errors, retried } = loseFirstScript(limiter, "free", lost);
    gate.release();
    await first;
    await retried;
    if (next) await expect(next).resolves.toBe("recovered");
    expect(errors).toEqual([failure]);
    expect(await limiter.running()).toBe(0);
    expect(await limiter.done()).toBe(queued ? 2 : 1);
    expect(await limiter.currentReservoir()).toBe(queued ? 0 : 1);
  });
}

test("A late release leaves expired Redis keys alone", async ({ makeLimiter }) => {
  const limiter = makeLimiter({ timeout: 60000 });
  await limiter.ready();
  const keys = limiterKeys(limiter);
  await runCommand(limiter, "del", keys);
  expect(await redisStore(limiter).__free__("expired", 1)).toEqual({ running: 0 });
  expect(await runCommand(limiter, "exists", keys)).toBe(0);
});

for (const event of ["empty", "scheduled"] as const) {
  test(`Stopping on ${event} releases the registered slot for a peer`, async ({ makeLimiter }) => {
    const options = { id: "stop-shared", maxConcurrent: 1, timeout: 60000 };
    const owner = makeLimiter({ ...options, heartbeatWhenIdle: true });
    const peer = makeLimiter(options);
    await Promise.all([owner.ready(), peer.ready()]);
    // Both events fire after Redis grants the slot. Only scheduled has entered _run.
    let stopped: Promise<void> | undefined;
    owner.once(event, () => {
      stopped = owner.stop();
    });
    await expect(owner.schedule(async () => {})).rejects.toMatchObject({ code: "DROPPED" });
    await stopped;
    expect(await peer.running()).toBe(0);
    expect(await peer.done()).toBe(0);
    await peer.schedule(async () => {});
  });
}

test("stop() can finish while Redis is still holding a release", async ({ makeLimiter }) => {
  const limiter = makeLimiter({ maxConcurrent: 1 });
  await limiter.ready();
  const { connection } = redisStore(limiter);
  const run = connection.__runScript__.bind(connection);
  const pending = deferred();
  const resume = deferred();
  connection.__runScript__ = async (name, id, args) => {
    if (name === "free") {
      pending.release();
      await resume.signal;
    }
    return run(name, id, args);
  };

  let stopped: Promise<void> | undefined;
  limiter.once("scheduled", () => {
    stopped = limiter.stop();
  });
  try {
    await expect(limiter.schedule(async () => {})).rejects.toMatchObject({ code: "DROPPED" });
    await pending.signal;
    await stopped;
    expect(await limiter.running()).toBe(1);
  } finally {
    resume.release();
  }
  await waitForState(async () => expect(await limiter.running()).toBe(0));
});

test("A lost register reply releases the slot and retries the queued job once", async ({
  makeLimiter,
}) => {
  const limiter = makeLimiter(
    { maxConcurrent: 1, timeout: 60000, heartbeatInterval: 20, reservoir: 2 },
    { expectErrors: true },
  );
  await limiter.ready();
  const { failure, errors } = loseFirstScript(limiter, "register", "reply");
  let executions = 0;
  await limiter.schedule(async () => ++executions);
  expect(executions).toBe(1);
  // Both successful registrations consume quota even though the task runs once.
  expect(await limiter.currentReservoir()).toBe(0);
  expect(errors).toEqual([failure]);
  expect(await limiter.running()).toBe(0);
  expect(await limiter.clusterQueued()).toBe(0);
  expect(await limiter.done()).toBe(1);
});

for (const { scenario, stopOn, lost } of [
  { scenario: "completed job", stopOn: null, lost: "request" },
  { scenario: "finishing job", stopOn: "done", lost: "request" },
  { scenario: "dropped job", stopOn: "scheduled", lost: "request" },
  { scenario: "lost cancellation reply", stopOn: "scheduled", lost: "reply" },
  { scenario: "lost registration reply", stopOn: "error", lost: "reply" },
] as const) {
  test(`stop() flushes releases before disconnect for a ${scenario}`, async ({ makeLimiter }) => {
    const options = { id: "shutdown", maxConcurrent: 1, heartbeatInterval: 60000, reservoir: 2 };
    const owner = makeLimiter(options, { expectErrors: true });
    const peer = makeLimiter(options);
    await Promise.all([owner.ready(), peer.ready()]);
    const target = stopOn === "error" ? "register" : "free";
    const { failure, errors } = loseFirstScript(owner, target, lost);

    // The done event fires just before free starts. The scheduled event
    // fires after registration but before the execution timer can run.
    let stopped: Promise<void> | undefined;
    if (stopOn) {
      owner.once(stopOn, () => {
        stopped = owner.stop();
      });
    }
    const job = owner.schedule(async () => {});
    const ran = stopOn === null || stopOn === "done";
    if (ran) await job;
    else await expect(job).rejects.toMatchObject({ code: "DROPPED" });
    await (stopped ?? owner.stop());
    await owner.disconnect(false);
    expect(errors).toEqual([failure]);
    expect(await peer.running()).toBe(0);
    expect(await peer.clusterQueued()).toBe(0);
    expect(await peer.done()).toBe(ran ? 1 : 0);
    expect(await peer.currentReservoir()).toBe(1);
  });
}
