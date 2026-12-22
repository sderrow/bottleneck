import lua from "./lua/index";

function source(file: string): string {
  const script = lua[file];
  if (script == null) throw new Error(`Missing Redis script: ${file}`);
  return script;
}

const headers = {
  refs: source("refs.lua"),
  validate_keys: source("validate_keys.lua"),
  validate_client: source("validate_client.lua"),
  refresh_expiration: source("refresh_expiration.lua"),
  process_tick: source("process_tick.lua"),
  conditions_check: source("conditions_check.lua"),
  get_time: source("get_time.lua"),
};

export const allKeys = (id: string): string[] => [
  // HASH
  `b_${id}_settings`,

  // HASH
  // job index -> weight
  `b_${id}_job_weights`,

  // ZSET
  // job index -> expiration
  `b_${id}_job_expirations`,

  // HASH
  // job index -> client
  `b_${id}_job_clients`,

  // ZSET
  // client -> sum running
  `b_${id}_client_running`,

  // HASH
  // client -> num queued
  `b_${id}_client_num_queued`,

  // ZSET
  // client -> last job registered
  `b_${id}_client_last_registered`,

  // ZSET
  // client -> last seen
  `b_${id}_client_last_seen`,
];

// Redis sends Lua true/false as 1/null and ends an array at its first nil.
type LuaBoolean = 1 | null;

/** "retry" returns a registration whose job is still queued, "drop" one whose job is gone. */
export type Cancellation = "retry" | "drop";

/** What each script takes and returns. Keep in step with the .lua files: nothing checks replies at runtime. */
type Scripts = {
  init: { args: [clear: 0 | 1, version: string, ...settings: string[]]; reply: [] };
  group_check: { args: []; reply: LuaBoolean };
  register_client: { args: [queued: number]; reply: [] };
  blacklist_client: { args: [client: string]; reply: [] };
  heartbeat: {
    args: [pending: number];
    // undefined when the keys are missing, see runScript
    reply: [orphaned: number, refillIn: number | null, capacity?: number] | undefined;
  };
  update_settings: { args: string[]; reply: [] };
  running: { args: []; reply: number };
  queued: { args: []; reply: number };
  done: { args: []; reply: number };
  check: { args: [weight: number]; reply: LuaBoolean };
  submit: {
    args: [queueLength: number, weight: number];
    reply: [reachedHWM: LuaBoolean, blocked: LuaBoolean, strategy?: number];
  };
  register: {
    args: [index: string, weight: number, expiration: number | ""];
    reply: [success: 1, wait: number, reservoir?: number] | [success: null, refillIn?: number];
  };
  free: { args: [index: string, cancellation: Cancellation | ""]; reply: number };
  current_reservoir: { args: []; reply: number | null };
  increment_reservoir: { args: [incr: number]; reply: number };
};

export type ScriptName = keyof Scripts;
export type ScriptCall = {
  [Name in ScriptName]: [name: Name, args: Scripts[Name]["args"]];
}[ScriptName];
export type ScriptReply<Name extends ScriptName> = Scripts[Name]["reply"];

type Template = {
  keys: typeof allKeys;
  headers: (keyof typeof headers)[];
  refresh_expiration: boolean;
  code: string;
};

const templates = {
  init: {
    keys: allKeys,
    headers: ["process_tick"],
    refresh_expiration: true,
    code: source("init.lua"),
  },
  group_check: {
    keys: allKeys,
    headers: [],
    refresh_expiration: false,
    code: source("group_check.lua"),
  },
  register_client: {
    keys: allKeys,
    headers: ["validate_keys"],
    refresh_expiration: true,
    code: source("register_client.lua"),
  },
  blacklist_client: {
    keys: allKeys,
    headers: ["validate_keys", "validate_client"],
    refresh_expiration: false,
    code: source("blacklist_client.lua"),
  },
  heartbeat: {
    keys: allKeys,
    headers: ["validate_keys", "validate_client", "process_tick"],
    refresh_expiration: true,
    code: source("heartbeat.lua"),
  },
  update_settings: {
    keys: allKeys,
    headers: ["validate_keys", "validate_client", "process_tick"],
    refresh_expiration: true,
    code: source("update_settings.lua"),
  },
  running: {
    keys: allKeys,
    headers: ["validate_keys", "validate_client", "process_tick"],
    refresh_expiration: false,
    code: source("running.lua"),
  },
  queued: {
    keys: allKeys,
    headers: ["validate_keys", "validate_client"],
    refresh_expiration: false,
    code: source("queued.lua"),
  },
  done: {
    keys: allKeys,
    headers: ["validate_keys", "validate_client", "process_tick"],
    refresh_expiration: false,
    code: source("done.lua"),
  },
  check: {
    keys: allKeys,
    headers: ["validate_keys", "validate_client", "process_tick", "conditions_check"],
    refresh_expiration: false,
    code: source("check.lua"),
  },
  submit: {
    keys: allKeys,
    headers: ["validate_keys", "validate_client", "process_tick", "conditions_check"],
    refresh_expiration: true,
    code: source("submit.lua"),
  },
  register: {
    keys: allKeys,
    headers: ["validate_keys", "validate_client", "process_tick", "conditions_check"],
    refresh_expiration: true,
    code: source("register.lua"),
  },
  free: {
    keys: allKeys,
    headers: ["validate_keys", "validate_client", "process_tick"],
    refresh_expiration: true,
    code: source("free.lua"),
  },
  current_reservoir: {
    keys: allKeys,
    headers: ["validate_keys", "validate_client", "process_tick"],
    refresh_expiration: false,
    code: source("current_reservoir.lua"),
  },
  increment_reservoir: {
    keys: allKeys,
    headers: ["validate_keys", "validate_client", "process_tick"],
    refresh_expiration: true,
    code: source("increment_reservoir.lua"),
  },
} satisfies Record<ScriptName, Template>;

export const names = Object.keys(templates) as ScriptName[];

export const keys = (name: ScriptName, id: string): string[] => templates[name].keys(id);

export const payload = (name: ScriptName): string => {
  const template: Template = templates[name];
  return Array.prototype
    .concat(
      headers.refs,
      template.headers.map((h) => headers[h]),
      template.refresh_expiration ? headers.refresh_expiration : "",
      template.code,
    )
    .join("\n");
};
