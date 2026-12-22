import type Bottleneck from "../Bottleneck";
import type { StoreOptions } from "../types";
import type { IORedisLib, NodeRedisLib, RedisClients } from "./redis-types";
import type { ScriptName } from "./Scripts";
import { runDetached, setDetachedInterval, setDetachedTimeout } from "../async-context";
import BottleneckError from "../BottleneckError";
import { load, overwrite } from "../parser";
import IORedisConnection from "./IORedisConnection";
import RedisConnection from "./RedisConnection";

const STOP_RELEASE_TIMEOUT_MS = 1000;

// "retry" returns a registration whose job is still queued, "drop" one whose job is gone.
type Cancellation = "retry" | "drop";
type Release = { cancellation?: Cancellation; request?: Promise<unknown> };

class RedisDatastore {
  /** @internal */
  _disconnecting = false;
  _orphaned = 0;
  instance: Bottleneck;
  storeOptions: StoreOptions;
  Redis: NodeRedisLib | IORedisLib | null = null;
  clientOptions: object = {};
  clusterNodes: unknown = null;
  Promise: PromiseConstructor = Promise;
  timeout: number | null = null;
  heartbeatInterval = 5000;
  heartbeatWhenIdle = false;
  clientTimeout = 10000;
  clearDatastore = false;
  connection!: RedisConnection | IORedisConnection;
  originalId: string;
  clientId: string;
  sharedConnection: boolean;
  clients: Partial<RedisClients> = {};
  capacityPriorityCounters: Record<string, ReturnType<typeof setTimeout>> = {};
  heartbeat: ReturnType<typeof setInterval> | undefined;
  /** @internal */
  _refillTimer: ReturnType<typeof setTimeout> | undefined;
  ready: Promise<RedisClients>;
  /** @internal Slots to give back that Redis hasn't confirmed yet, by job index. */
  _pendingReleases = new Map<string, Release>();

  constructor(instance: Bottleneck, storeOptions: StoreOptions, storeInstanceOptions: object) {
    this.instance = instance;
    this.storeOptions = storeOptions;
    this.originalId = this.instance.id;
    this.clientId = this.instance._randomIndex();
    load(storeInstanceOptions, storeInstanceOptions, this);
    this.clients = {};
    this.capacityPriorityCounters = {};
    this.sharedConnection = this.connection != null;

    if (!this.connection) {
      if (this.instance.datastore === "redis") {
        // Socket setup outlives the constructing caller: the subscriber
        // socket keeps its creation context, so creating it inside a traced
        // request would drain pub/sub jobs (and their EVALSHA calls) into
        // that request's trace for the limiter's whole lifetime.
        this.connection = runDetached(
          () =>
            new RedisConnection({
              Redis: this.Redis,
              clientOptions: this.clientOptions,
              Events: this.instance.Events,
            }),
        );
      } else if (this.instance.datastore === "ioredis") {
        this.connection = runDetached(
          () =>
            new IORedisConnection({
              Redis: this.Redis,
              clientOptions: this.clientOptions,
              clusterNodes: this.clusterNodes,
              Events: this.instance.Events,
            }),
        );
      } else {
        throw new BottleneckError(
          `Invalid datastore type: ${this.instance.datastore}`,
          "INVALID_DATASTORE",
        );
      }
    }

    this.instance.connection = this.connection;
    this.instance.datastore = this.connection.datastore;

    this.ready = this._initReady();
    // Stored init promise: consumers await `ready` lazily, so suppress the
    // unhandled-rejection that would fire before anyone attaches a handler.
    this.ready.catch(() => {});
  }

  /** @internal */
  async _initReady(): Promise<RedisClients> {
    const clients: RedisClients = await this.connection.ready;
    this.clients = clients;
    await this.runScript("init", this.prepareInitSettings(this.clearDatastore));
    await this.connection.__addLimiter__(this.instance);
    await this.runScript("register_client", [this.instance.queued()]);
    if (!this._disconnecting) {
      // Beat at least twice per key timeout, or the keys expire under running jobs.
      const interval =
        this.timeout == null
          ? this.heartbeatInterval
          : Math.min(this.heartbeatInterval, this.timeout / 2);
      this.heartbeat = setDetachedInterval(() => this._heartbeat(), interval);
      this.heartbeat.unref?.();
    }
    return clients;
  }

  /** @internal */
  async _heartbeat(): Promise<void> {
    if (this.connection.terminated) return;
    for (const [index, { cancellation, request }] of this._pendingReleases) {
      if (!request) this._release(index, cancellation);
    }
    if (!this.heartbeatWhenIdle && this._isIdle()) return;
    try {
      const [running, refillIn, capacity] = ((await this.runScript(
        "heartbeat",
        this._heartbeatArgs(),
      )) ?? [0]) as [orphaned: number, refillIn?: number | null, capacity?: number];
      if (running > 0 || this._orphaned > 0) {
        this._orphaned = running;
        this.instance.Events.trigger("orphaned-jobs", { running });
      }
      this._wakeOnRefill(refillIn);
      // Recovers a queue that missed the capacity message, e.g. on reconnect.
      if (!this._disconnecting && this.instance.queued() > 0) {
        await this.instance._drainAll(capacity);
      }
    } catch (e) {
      if (!this._disconnecting) {
        this.instance.Events.trigger("error", e);
      }
    }
  }

  /**
   * Nothing for a heartbeat to maintain: the next script call re-registers this
   * client if it was pruned and applies any elapsed reservoir intervals.
   * @internal
   */
  _isIdle(): boolean {
    if (this._hasJobs()) return false;
    // Orphans already reported still owe their listener a final `running: 0`.
    return this._orphaned === 0 || this.instance.Events.listenerCount("orphaned-jobs") === 0;
  }

  /** @internal */
  _hasJobs(): boolean {
    const [received, queued, running, executing] = this.instance._states.counts;
    return received + queued + running + executing > 0;
  }

  /** @internal Whether jobs are running, and the weight of the next queued job. */
  _heartbeatArgs(): string[] {
    const [, , running, executing] = this.instance._states.counts;
    const next = this.instance.queued() > 0 ? this.instance._queues.getFirst().first() : undefined;
    return this.prepareArray([running + executing > 0 ? 1 : 0, next?.options.weight]);
  }

  /**
   * Idle clients don't look for refills, so a waiting queue checks when the next
   * one is due. Later refills are left to the regular heartbeat.
   * @internal
   */
  _wakeOnRefill(refillIn: number | null | undefined): void {
    clearTimeout(this._refillTimer);
    if (!refillIn || refillIn > this.heartbeatInterval || this.instance.queued() === 0) return;
    this._refillTimer = setDetachedTimeout(() => this._heartbeat(), refillIn);
    this._refillTimer.unref?.();
  }

  /** @internal */
  async __publish__(message: string): Promise<unknown> {
    const { client } = await this.ready;
    return client.publish(this.instance.channel(), `message:${message.toString()}`);
  }

  async onMessage(_channel: string, message: string): Promise<unknown> {
    try {
      const pos = message.indexOf(":");
      const [type, data] = [message.slice(0, pos), message.slice(pos + 1)];
      if (type === "capacity") {
        return await this.instance._drainAll(data.length > 0 ? ~~data : undefined);
      } else if (type === "capacity-priority") {
        const [rawCapacity = "", priorityClient, counter = ""] = data.split(":");
        const capacity = rawCapacity.length > 0 ? ~~rawCapacity : undefined;
        if (priorityClient === this.clientId) {
          this.instance.Events.trigger("capacity-priority", capacity);
          const drained = await this.instance._drainAll(capacity);
          const newCapacity = capacity != null ? capacity - (drained || 0) : "";
          const { client } = this.clients;
          if (client == null) {
            throw new BottleneckError("Received a Redis message before the client was ready");
          }
          return await client.publish(
            this.instance.channel(),
            `capacity-priority:${newCapacity}::${counter}`,
          );
        } else if (priorityClient === "") {
          clearTimeout(this.capacityPriorityCounters[counter]);
          delete this.capacityPriorityCounters[counter];
          return this.instance._drainAll(capacity);
        } else {
          return (this.capacityPriorityCounters[counter] = setDetachedTimeout(async () => {
            try {
              delete this.capacityPriorityCounters[counter];
              await this.runScript("blacklist_client", [priorityClient]);
              return await this.instance._drainAll(capacity);
            } catch (e) {
              if (!this._disconnecting) {
                return this.instance.Events.trigger("error", e);
              }
            }
          }, 1000));
        }
      } else if (type === "message") {
        return this.instance.Events.trigger("message", data);
      } else if (type === "blocked") {
        return await this.instance._dropAllQueued();
      }
    } catch (error) {
      const e = error;
      if (!this._disconnecting) {
        return this.instance.Events.trigger("error", e);
      }
    }
  }

  /** @internal */
  async __disconnect__(flush?: boolean): Promise<unknown> {
    this._disconnecting = true;
    clearInterval(this.heartbeat);
    clearTimeout(this._refillTimer);
    if (this.sharedConnection) {
      await this.connection.__removeLimiter__(this.instance);
    } else {
      return this.connection.disconnect(flush);
    }
  }

  async runScript(name: ScriptName, args: unknown[]): Promise<unknown> {
    if (name !== "init" && name !== "register_client") {
      await this.ready;
    }
    const all_args = [Date.now(), this.clientId, ...args] as unknown[];
    this.instance.Events.trigger("debug", `Calling Redis script: ${name}.lua`, all_args);
    try {
      return await this.connection.__runScript__(name, this.originalId, all_args);
    } catch (e) {
      if (
        typeof (e as Error).message === "string" &&
        (e as Error).message.match(/^(.*\s)?SETTINGS_KEY_NOT_FOUND$/) !== null
      ) {
        if (name === "heartbeat") {
          return undefined;
        }
        // Nothing left to release, and a late release must not recreate expired keys.
        if (name === "free") {
          return 0;
        }
        await this.runScript("init", this.prepareInitSettings(false));
        return this.runScript(name, args);
      } else if (
        typeof (e as Error).message === "string" &&
        (e as Error).message.match(/^(.*\s)?UNKNOWN_CLIENT$/) !== null
      ) {
        await this.runScript("register_client", [this.instance.queued()]);
        return this.runScript(name, args);
      } else {
        throw e;
      }
    }
  }

  prepareArray(arr: unknown[]): string[] {
    return arr.map((x) => (x != null ? x.toString() : ""));
  }

  prepareObject(obj: object): string[] {
    const arr: string[] = [];
    for (const [k, v] of Object.entries(obj)) {
      arr.push(k, v != null ? v.toString() : "");
    }
    return arr;
  }

  prepareInitSettings(clear: boolean): string[] {
    const args = this.prepareObject(
      Object.assign({}, this.storeOptions, {
        id: this.originalId,
        version: this.instance.version,
        groupTimeout: this.timeout,
        clientTimeout: this.clientTimeout,
      }),
    );
    (args as unknown[]).unshift(clear ? 1 : 0, this.instance.version);
    return args;
  }

  convertBool(b: unknown): boolean {
    return !!b;
  }

  /** @internal */
  async __updateSettings__(options: StoreOptions): Promise<StoreOptions> {
    await this.runScript("update_settings", this.prepareObject(options));
    return overwrite(options, options, this.storeOptions);
  }

  /** @internal */
  __running__(): Promise<unknown> {
    return this.runScript("running", []);
  }

  /** @internal */
  __queued__(): Promise<unknown> {
    return this.runScript("queued", []);
  }

  /** @internal */
  __done__(): Promise<unknown> {
    return this.runScript("done", []);
  }

  /** @internal */
  async __groupCheck__(): Promise<boolean> {
    // A queue can outlive its keys while it waits for orphaned slots to expire.
    if (this._hasJobs()) return false;
    const expired = this.convertBool(await this.runScript("group_check", []));
    return expired && !this._hasJobs();
  }

  /** @internal */
  __incrementReservoir__(incr: number): Promise<unknown> {
    return this.runScript("increment_reservoir", [incr]);
  }

  /** @internal */
  __currentReservoir__(): Promise<unknown> {
    return this.runScript("current_reservoir", []);
  }

  /** @internal */
  async __check__(weight: number): Promise<boolean> {
    return this.convertBool(await this.runScript("check", this.prepareArray([weight])));
  }

  /** @internal */
  async __register__(
    index: string,
    weight: number,
    expiration: unknown,
  ): Promise<{
    success: boolean;
    wait: unknown;
    reservoir: unknown;
  }> {
    let reply: unknown;
    try {
      reply = await this.runScript("register", this.prepareArray([index, weight, expiration]));
    } catch (error) {
      // Redis may have reserved the slot even though the job stays queued.
      this._pendingReleases.set(index, { cancellation: "retry" });
      throw error;
    }
    const [success, wait, reservoir] = reply as unknown[];

    if (!success) this._wakeOnRefill(wait as number | null);
    return {
      success: this.convertBool(success),
      wait,
      reservoir,
    };
  }

  /** @internal */
  async __submit__(
    queueLength: number,
    weight: number,
  ): Promise<{
    reachedHWM: boolean;
    blocked: boolean;
    strategy: unknown;
  }> {
    try {
      const [reachedHWM, blocked, strategy] = Array.from(
        (await this.runScript("submit", this.prepareArray([queueLength, weight]))) as unknown[],
      );
      return {
        reachedHWM: this.convertBool(reachedHWM),
        blocked: this.convertBool(blocked),
        strategy,
      };
    } catch (e) {
      if (/^(ERR )?OVERWEIGHT/.test((e as Error).message)) {
        const [, weight2, maxConcurrent] = (e as Error).message.split(":");
        throw new BottleneckError(
          `Impossible to add a job having a weight of ${weight2} to a limiter having a maxConcurrent setting of ${maxConcurrent}`,
          "OVERWEIGHT",
        );
      } else {
        throw e;
      }
    }
  }

  /** @internal */
  async __free__(
    index: string,
    _weight?: number,
    cancellation?: Cancellation,
  ): Promise<{ running: unknown }> {
    const request = this.runScript("free", this.prepareArray([index, cancellation]));
    const release: Release = { cancellation, request };
    this._pendingReleases.set(index, release);
    try {
      const running = await request;
      this._pendingReleases.delete(index);
      return { running };
    } catch (error) {
      // The next heartbeat tick retries it.
      release.request = undefined;
      throw error;
    }
  }

  /** @internal */
  async _release(index: string, cancellation?: Cancellation): Promise<void> {
    try {
      await this.__free__(index, undefined, cancellation);
    } catch (error) {
      if (!this._disconnecting) this.instance.Events.trigger("error", error);
    }
  }

  /** @internal */
  __cancel__(index: string): void {
    this._release(index, "drop");
  }

  /** @internal Wait for outstanding releases, retrying each failure once. */
  async __flushReleases__(): Promise<void> {
    if (this._pendingReleases.size === 0) return;
    const releases = Array.from(this._pendingReleases, async ([index, release]) => {
      await release.request?.catch(() => {});
      if (!this._disconnecting && this._pendingReleases.get(index) === release) {
        // The queue is gone, so a lost registration has no job to return to it.
        await this._release(index, release.cancellation && "drop");
      }
    });
    let timer: ReturnType<typeof setTimeout> | undefined;
    const deadline = new Promise<void>((resolve) => {
      timer = setTimeout(resolve, STOP_RELEASE_TIMEOUT_MS);
    });
    await Promise.race([Promise.all(releases), deadline]);
    clearTimeout(timer);
  }
}

export default RedisDatastore;
