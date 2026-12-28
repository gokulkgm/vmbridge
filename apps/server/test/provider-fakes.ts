import { mkdtempSync, rmSync } from "node:fs";
import { createServer, type IncomingMessage } from "node:http";
import { tmpdir } from "node:os";
import { join, posix } from "node:path";
import { Sandbox as RailwaySandbox, type ExecHandle, type ExecResult, type SandboxCheckpointInfo, type SandboxInfo as RailwayInfo } from "railway";
import { providers, type Driver } from "../src/providers/index.ts";

/**
 * Fake provider accounts, answering on the global fetch as each provider's API does, or on a socket for Docker. The real SDK adapters and packages
 * run on top, and refuse an answer that lacks what they need, which keeps these honest.
 */

type Json = Record<string, unknown>;

export interface Call {
  method: string;
  url: URL;
  headers: Headers;
  body: Json;
  /** The request itself, for a body that is not JSON. */
  request: Request;
}

export interface FakeVm {
  id: string;
  awake: boolean;
  /** What the driver sent to create it. */
  request: Json;
  createdAt: string;
}

export class FakeAccount {
  /** The only key the provider accepts. */
  key = "live_5a1f0c_secret";
  readonly vms = new Map<string, FakeVm>();
  /** Base snapshots and checkpoints, by the ID or name the driver knows them by. */
  readonly snapshots = new Set<string>();
  readonly calls: Call[] = [];
  /** The HTTP status every create is refused with, such as 429 for a full plan. */
  refuseCreate?: number;
  /** Creates still make a VM, but it cannot be set up. E2B template builds fail too. */
  setupFails = false;
  /** States the next looks at a VM show before its real one, such as `stopping`. Daytona refuses changes until then. */
  readonly passing: string[] = [];
  /** Answers requests to the daemon in an E2B or bead VM, which otherwise says that everything worked. */
  guest?: (id: string, call: Call) => Response | Promise<Response>;
  /** E2B's templates, which fix a VM's size. */
  readonly templates = [{ templateID: "tpl-4x4", names: ["team/vmbridge-4cpu-4gb"] }];

  add(request: Json): FakeVm {
    const vm = { id: crypto.randomUUID(), awake: true, request, createdAt: new Date().toISOString() };
    this.vms.set(vm.id, vm);
    return vm;
  }

  snapshot(name: string = crypto.randomUUID()) {
    this.snapshots.add(name);
    return name;
  }

  /** The calls whose method and path match, such as `/^POST .*\/pause$/`. */
  sent(pattern: RegExp) {
    return this.calls.filter((call) => pattern.test(`${call.method} ${call.url.pathname}`));
  }
}

type Route = (account: FakeAccount, call: Call) => Response | Json | Json[] | Promise<Response | Json | Json[]>;

const refuse = (status: number, message: string) => Response.json({ message }, { status });
const missing = () => refuse(404, "It does not exist.");
/** Some providers repeat the key they refused, so the fakes all do. */
const badKey = (sent: string | null) => refuse(401, `The API key ${sent} is not valid.`);
const matches = (labels: Json, wanted: Json) => Object.entries(wanted).every(([name, value]) => labels[name] === value);

/** One message of a Connect stream, as the daemon in an E2B or bead VM sends a command's output. The last has flag 2. */
export function connectFrame(message: Json, flag = 0) {
  const data = Buffer.from(JSON.stringify(message));
  const head = Buffer.alloc(5);
  head.writeUInt8(flag);
  head.writeUInt32BE(data.length, 1);
  return Buffer.concat([head, data]);
}

/** A command that ran and exited 0. */
function ranCommand() {
  // bead's driver has every command print its process group first.
  const events = [{ start: { pid: 7 } }, { data: { stdout: btoa("7\n") } }, { end: { exitCode: 0, exited: true, status: "exit status 0" } }];
  return new Response(Buffer.concat([...events.map((event) => connectFrame({ event })), connectFrame({}, 2)]), { headers: { "content-type": "application/connect+json" } });
}

/** E2B's API, which bead's SDK speaks too. Everything that is not on an `api.` host is the VM's own daemon. */
const e2bRoute: Route = (account, call) => {
  const { method, url, headers, body } = call;
  if (!url.host.startsWith("api.")) {
    // Such as 49983-<id>.bead.run.
    if (account.guest) return account.guest(url.host.slice(url.host.indexOf("-") + 1, url.host.indexOf(".")), call);
    if (url.pathname === "/filesystem.Filesystem/Stat") return { entry: { name: "workspace", path: "/workspace", type: "FILE_TYPE_DIRECTORY" } };
    if (url.pathname === "/process.Process/Start") return ranCommand();
    return url.pathname === "/files" ? [] : new Response("{}", { headers: { "content-type": "application/json" } });
  }
  if (headers.get("x-api-key") !== account.key) return badKey(headers.get("x-api-key"));
  const route = `${method} ${url.pathname}`;
  const connection = (vm: FakeVm) => ({ sandboxID: vm.id, templateID: "tpl", envdVersion: account.setupFails ? "0.0.1" : "0.6.3", envdAccessToken: "envd-token" });
  const info = (vm: FakeVm) => ({
    ...connection(vm),
    metadata: vm.request.metadata,
    state: vm.awake ? "running" : "paused",
    startedAt: vm.createdAt,
    endAt: vm.createdAt,
    cpuCount: 4,
    memoryMB: 4096,
  });
  if (route === "GET /templates") return account.templates;
  if (route === "POST /v3/templates") return { templateID: `built-${String(body.name)}`, buildID: "build-1" };
  if (url.pathname.endsWith("/builds/build-1")) return new Response(null, { status: 202 });
  if (url.pathname.endsWith("/builds/build-1/status")) return { status: account.setupFails ? "error" : "ready", logEntries: [] };
  if (route === "POST /v2/sandboxes") {
    if (account.refuseCreate) return refuse(account.refuseCreate, "No VM for you.");
    return connection(account.add(body));
  }
  if (route === "GET /v2/sandboxes") {
    const wanted = Object.fromEntries([...new URLSearchParams(url.searchParams.get("metadata") ?? "")].map((pair) => pair.map(decodeURIComponent)));
    return [...account.vms.values()].filter((vm) => matches(vm.request.metadata as Json, wanted)).map(info);
  }
  if (method === "DELETE" && url.pathname.startsWith("/templates/")) return account.snapshots.delete(decodeURIComponent(url.pathname.slice(11))) ? {} : missing();
  const [, id, action] = /\/sandboxes\/([^/]+)(?:\/(\w+))?$/.exec(url.pathname) ?? [];
  const vm = account.vms.get(id ?? "");
  if (!vm) return missing();
  if (method === "DELETE") account.vms.delete(vm.id);
  else if (action === "snapshots") return { snapshotID: account.snapshot(), names: [] };
  else if (action === "pause") vm.awake = false;
  else if (action === "connect") {
    vm.awake = true;
    return connection(vm);
  } else if (method === "GET") return info(vm);
  return new Response(null, { status: 204 });
};

const daytonaRoute: Route = (account, { method, url, headers, body }) => {
  const sent = headers.get("authorization");
  if (sent !== `Bearer ${account.key}`) return badKey(sent);
  const path = url.pathname.replace(/^\/api/, "");
  const settled = (vm: FakeVm) => (account.setupFails ? "error" : vm.awake ? "started" : "stopped");
  const info = (vm: FakeVm, state = settled(vm)) => ({ id: vm.id, labels: vm.request.labels, state, createdAt: vm.createdAt, errorReason: null });
  if (path === "/sandbox" && method === "POST") {
    if (account.refuseCreate) return refuse(account.refuseCreate, "No VM for you.");
    return info(account.add(body), "creating");
  }
  if (path === "/sandbox") {
    const wanted = JSON.parse(url.searchParams.get("labels") ?? "{}") as Json;
    return { items: [...account.vms.values()].filter((vm) => matches(vm.request.labels as Json, wanted)).map((vm) => info(vm)), nextCursor: null };
  }
  const [, kind, id = "", action] = /^\/(sandbox|snapshots)\/([^/]+)(?:\/(\w+))?$/.exec(path) ?? [];
  if (kind === "snapshots") {
    // Found by name, deleted by ID.
    const name = id.replace(/^id-of-/, "");
    if (!account.snapshots.has(name) || (method === "DELETE") !== id.startsWith("id-of-")) return missing();
    if (method === "DELETE") account.snapshots.delete(name);
    return { id: `id-of-${name}`, name, state: "active" };
  }
  const vm = account.vms.get(id);
  if (!vm) return missing();
  if (method === "DELETE") {
    if (account.passing.length > 0) return refuse(409, "Sandbox state change in progress");
    account.vms.delete(vm.id);
  } else if (action === "stop") vm.awake = false;
  else if (action === "start") {
    if (account.passing.length > 0) return refuse(409, "Sandbox state change in progress");
    vm.awake = true;
  } else if (action === "snapshot") account.snapshot(String(body.name));
  return info(vm, method === "GET" ? (account.passing.shift() ?? settled(vm)) : settled(vm));
};

const freestyleRoute: Route = (account, { method, url, headers, body }) => {
  const sent = headers.get("authorization");
  if (sent !== `Bearer ${account.key}`) return badKey(sent);
  const info = (vm: FakeVm) => ({
    id: vm.id,
    state: vm.awake ? "running" : "paused",
    metadata: vm.request.metadata,
    idleTimeoutSeconds: vm.request.idleTimeoutSeconds,
    vpcs: [],
    createdAt: vm.createdAt,
  });
  if (url.pathname === "/v5/vms" && method === "POST") {
    if (account.refuseCreate) return refuse(account.refuseCreate, "No VM for you.");
    const vm = account.add(body);
    return { ...info(vm), firewallRules: [{ action: "allow", source: { vmId: vm.id }, destination: { public: true } }], tlsRules: [] };
  }
  if (url.pathname === "/v5/vms") return { vms: [...account.vms.values()].map(info), totalCount: account.vms.size };
  const [, kind, id = "", action] = /^\/v5\/(vms|snapshots)\/([^/]+)(?:\/(.+))?$/.exec(url.pathname) ?? [];
  if (kind === "snapshots") return account.snapshots.delete(id) ? {} : missing();
  const vm = account.vms.get(id);
  if (!vm) return missing();
  if (method === "DELETE") account.vms.delete(vm.id);
  else if (action === "pause") vm.awake = false;
  else if (action === "start") vm.awake = true;
  else if (action === "snapshot") return { snapshotId: account.snapshot() };
  else if (action === "exec-await") return { statusCode: account.setupFails ? 1 : 0, stdout: "SDK_PREPARED:", stderr: "" };
  // The SDK then reads the key and labels from the VM's metadata.
  else if (action === "fs/read") return refuse(404, "No such file or directory (os error 2)");
  return info(vm);
};

const superserveRoute: Route = (account, { method, url, headers, body }) => {
  // The VM's own host takes the VM's token.
  if (url.host.startsWith("sandbox.")) return headers.get("x-access-token") === "vm-token" ? { stdout: "", stderr: "", exit_code: 0 } : badKey(null);
  const sent = headers.get("x-api-key");
  if (sent !== account.key) return badKey(sent);
  const info = (vm: FakeVm) => ({
    id: vm.id,
    status: vm.awake ? "active" : "paused",
    created_at: vm.createdAt,
    metadata: vm.request.metadata,
    timeout_seconds: vm.request.timeout_seconds,
    access_token: "vm-token",
  });
  if (url.pathname === "/sandboxes" && method === "POST") {
    if (account.refuseCreate) return refuse(account.refuseCreate, "No VM for you.");
    return info(account.add(body));
  }
  if (url.pathname === "/sandboxes") return [...account.vms.values()].map(info);
  const [, kind, id = "", action] = /^\/(sandboxes|snapshots)\/([^/]+)(?:\/(\w+))?$/.exec(url.pathname) ?? [];
  if (kind === "snapshots") return account.snapshots.delete(id) ? {} : missing();
  const vm = account.vms.get(id);
  if (!vm) return missing();
  if (method === "DELETE") account.vms.delete(vm.id);
  else if (action === "pause") vm.awake = false;
  else if (action === "activate" || action === "resume") vm.awake = true;
  else if (action === "snapshot") return { id: account.snapshot(), status: "ready" };
  // Read back while a VM from a base snapshot is set up.
  else if (method === "GET" && account.setupFails) return refuse(400, "Broken.");
  return info(vm);
};

/** Railway's GraphQL API. Commands and files use a WebSocket instead, which `fakeRailwayGuest` stands in for. */
const railwayRoute: Route = (account, { headers, body }) => {
  const sent = headers.get("authorization");
  if (sent !== `Bearer ${account.key}`) return badKey(sent);
  const [, operation = ""] = /(?:query|mutation) (\w+)/.exec(String(body.query)) ?? [];
  const variables = body.variables as Json;
  const id = String(variables.id);
  const info = (vm: FakeVm): RailwayInfo => ({
    id: vm.id,
    status: "RUNNING",
    networkIsolation: "PRIVATE",
    environmentId: "env-1",
    region: "us-west",
    createdAt: vm.createdAt,
    domains: (vm.request.publicDomains as { port: number }[]).map(({ port }) => ({ prefix: "p", port, domain: `${port}.up.railway.test` })),
  });
  const checkpoint = (key: string): SandboxCheckpointInfo => ({ id: `id-of-${key}`, key, environmentId: "env-1", createdAt: new Date().toISOString() });
  const nodes = () => ({ edges: [...account.vms.values()].map((vm) => ({ node: info(vm) })), pageInfo: { hasNextPage: false, endCursor: null } });
  switch (operation) {
    case "SandboxSdkRailwayList":
      return { data: { sandboxes: nodes() } };
    case "RailwaySandbox": {
      const vm = account.vms.get(id);
      return { data: { sandbox: vm ? info(vm) : null } };
    }
    case "RailwaySandboxCreate":
      if (account.refuseCreate) return refuse(account.refuseCreate, "No VM for you.");
      return { data: { sandboxCreate: info(account.add(variables.input as Json)) } };
    case "RailwaySandboxDestroy":
      return account.vms.delete(id) ? { data: { sandboxDestroy: true } } : { data: null, errors: [{ message: "Sandbox not found" }] };
    case "RailwaySandboxCheckpointCreate":
      return { data: { sandboxCheckpointCreate: checkpoint(account.snapshot(String(variables.name))) } };
    case "RailwaySandboxCheckpoints":
      return { data: { sandboxCheckpoints: [...account.snapshots].map(checkpoint) } };
    case "RailwaySandboxCheckpointDelete":
      return account.snapshots.delete(id.replace(/^id-of-/, "")) ? { data: { sandboxCheckpointDelete: true } } : { data: null, errors: [{ message: "Checkpoint not found" }] };
  }
  throw new Error(`The fake Railway API has no ${operation}.`);
};

/** Keeps the one file the SDK needs in a Railway VM, its key and labels, and answers the command that writes it. */
function fakeRailwayGuest(account: FakeAccount) {
  const files = new Map<string, string>();
  const real = Object.getOwnPropertyDescriptors(RailwaySandbox.prototype);
  Object.defineProperties(RailwaySandbox.prototype, {
    exec: {
      ...real.exec,
      value(this: RailwaySandbox, command: string) {
        const written = /printf %s '(.*)' > /.exec(command)?.[1];
        if (written && !account.setupFails) files.set(this.id, written);
        const result: ExecResult = { exitCode: account.setupFails ? 1 : 0, stdout: "", stderr: "", truncated: false, timedOut: false };
        return Promise.resolve(result) as unknown as ExecHandle;
      },
    },
    files: {
      ...real.files,
      get(this: RailwaySandbox) {
        return { read: async () => files.get(this.id), write: async () => {}, remove: async () => {} };
      },
    },
  });
  return () => Object.defineProperties(RailwaySandbox.prototype, { exec: real.exec, files: real.files });
}

const restores: (() => void)[] = [];

/** One frame of Docker's exec stream: the stream's number, then the length. */
function dockerFrame(text: string) {
  const body = Buffer.from(text);
  const head = Buffer.alloc(8);
  head[0] = 1;
  head.writeUInt32BE(body.length, 4);
  return Buffer.concat([head, body]);
}

interface PortBinding {
  HostIp: string;
  HostPort: string;
}

/**
 * Docker Engine's API on a socket that DOCKER_HOST names until `restoreProviders`. It runs nothing: commands are noted
 * and answered by `run`, as they would otherwise act on the computer the tests run on.
 */
export function fakeDocker() {
  const account = new FakeAccount();
  const dir = mkdtempSync(join(tmpdir(), "vmbridge-docker-"));
  const socketPath = join(dir, "docker.sock");
  const engine = {
    dir,
    socketPath,
    /** Every command run in a container. */
    commands: [] as string[][],
    run: (_command: string[], _stdin: string): { stdout?: string; exitCode?: number } => ({}),
    /** Containers that ended, as when the computer restarted. Their disk is kept. */
    ended: new Set<string>(),
    /** The labels of each image. */
    images: new Map<string, Json>([["node:22-bookworm", {}]]),
    /** Answers every request with this error, as an old or broken Docker would. */
    broken: null as { status: number; message: string } | null,
    start,
    stop,
  };
  const execs = new Map<string, { command: string[]; exitCode: number }>();
  let server = serve();

  function start() {
    server = serve();
  }
  async function stop() {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  }
  function serve() {
    const listening = createServer(async (request, response) => {
      let text = "";
      for await (const chunk of request) text += chunk;
      const [status, body] = answer(request, text ? (JSON.parse(text) as Json) : {});
      response.statusCode = status;
      response.end(body === undefined ? undefined : JSON.stringify(body));
    });
    listening.on("upgrade", (request, connection) => {
      const exec = execs.get(/\/exec\/([^/]+)\/start$/.exec(request.url ?? "")?.[1] ?? "")!;
      connection.write("HTTP/1.1 101 UPGRADED\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n");
      let stdin = "";
      connection.on("data", (chunk: Buffer) => (stdin += chunk));
      connection.on("end", () => {
        const { stdout = "", exitCode = account.setupFails ? 1 : 0 } = engine.run(exec.command, stdin);
        exec.exitCode = exitCode;
        if (stdout) connection.write(dockerFrame(stdout));
        connection.end();
      });
    });
    return listening.listen(socketPath);
  }

  const state = (vm: FakeVm) => (engine.ended.has(vm.id) ? "exited" : vm.awake ? "running" : "paused");
  const steps: Record<string, [from: string, apply: (vm: FakeVm) => void]> = {
    start: ["exited", (vm) => void (engine.ended.delete(vm.id), (vm.awake = true))],
    pause: ["running", (vm) => void (vm.awake = false)],
    unpause: ["paused", (vm) => void (vm.awake = true)],
    stop: ["running", (vm) => void engine.ended.add(vm.id)],
  };

  function answer(request: IncomingMessage, body: Json): [status: number, body?: unknown] {
    const method = request.method ?? "GET";
    const url = new URL((request.url ?? "").replace(/^\/v[\d.]+/, ""), "http://docker");
    account.calls.push({ method, url, headers: new Headers(), body, request: new Request(url.href, { method }) });
    if (engine.broken) return [engine.broken.status, { message: engine.broken.message }];
    const path = decodeURIComponent(url.pathname);
    const [, kind, id = "", action = ""] = path.split("/");
    const none: [number, unknown] = [404, { message: `No such ${kind}: ${id}` }];
    if (path === "/containers/create") {
      // A container has its image's labels too, unless it sets them itself.
      const Labels = { ...engine.images.get(String(body.Image)), ...(body.Labels as Json) };
      const vm = account.add({ ...body, Labels, Name: url.searchParams.get("name") });
      engine.ended.add(vm.id);
      return [201, { Id: vm.id }];
    }
    if (path === "/containers/json") {
      const wanted = Object.fromEntries((JSON.parse(url.searchParams.get("filters")!) as { label: string[] }).label.map((label) => label.split("=")));
      return [200, [...account.vms.values()].filter((vm) => matches(vm.request.Labels as Json, wanted)).map((vm) => ({ Id: vm.id }))];
    }
    if (path === "/commit") {
      const Id = account.snapshot(`sha256:${crypto.randomUUID()}`);
      engine.images.set(Id, { ...(account.vms.get(url.searchParams.get("container")!)!.request.Labels as Json), ...(body.Labels as Json) });
      return [201, { Id }];
    }
    if (kind === "exec") return [200, { Running: false, ExitCode: execs.get(id)!.exitCode }];
    if (kind === "images") {
      const Labels = engine.images.get(id) ?? (account.snapshots.has(id) ? {} : null);
      if (!Labels) return none;
      if (method !== "DELETE") return [200, { Id: id, Os: "linux", Architecture: "amd64", Config: { Labels } }];
      if ([...account.vms.values()].some((vm) => vm.request.Image === id)) return [409, { message: "conflict: image is being used by a container" }];
      engine.images.delete(id);
      account.snapshots.delete(id);
      return [200, []];
    }
    const vm = account.vms.get(id) ?? [...account.vms.values()].find((entry) => entry.request.Name === id);
    if (!vm) return none;
    if (method === "DELETE") return account.vms.delete(vm.id), [204];
    if (action === "exec") {
      if (state(vm) !== "running") return [409, { message: `Container ${id} is ${state(vm)}` }];
      const Id = crypto.randomUUID();
      engine.commands.push(body.Cmd as string[]);
      execs.set(Id, { command: body.Cmd as string[], exitCode: 0 });
      return [201, { Id }];
    }
    const step = steps[action];
    if (step) {
      if (state(vm) !== step[0]) return [409, { message: `Container ${id} is not ${step[0]}` }];
      step[1](vm);
      return [204];
    }
    const asked = (vm.request.HostConfig as { PortBindings?: Record<string, PortBinding[]> } | undefined)?.PortBindings ?? {};
    const Ports = Object.fromEntries(Object.entries(asked).map(([port, [bind]], index) => [port, [{ ...bind!, HostPort: String(40_000 + index) }]]));
    const State = { Running: state(vm) !== "exited", Paused: state(vm) === "paused", StartedAt: vm.createdAt };
    return [200, { Id: vm.id, Created: vm.createdAt, Config: { Labels: vm.request.Labels }, State, NetworkSettings: { Ports } }];
  }

  const before = process.env.DOCKER_HOST;
  process.env.DOCKER_HOST = `unix://${socketPath}`;
  restores.push(() => {
    if (before === undefined) delete process.env.DOCKER_HOST;
    else process.env.DOCKER_HOST = before;
    void stop();
    rmSync(dir, { recursive: true, force: true });
  });
  // Docker has no key to be wrong.
  return { account, engine, open: (_key?: string, _latest?: () => Record<string, string>): Driver => providers.docker.open({ values: {} }) };
}


type BlaxelFile = { type: "file" | "directory"; data: Uint8Array; mode: number; modified: number };
type BlaxelProcess = { status: string; exitCode: number; stdout: string; stderr: string };

/** Blaxel's control plane plus a small in-memory data plane for each sandbox. */
const blaxelFiles = new WeakMap<FakeAccount, Map<string, Map<string, BlaxelFile>>>();
const blaxelProcesses = new WeakMap<FakeAccount, Map<string, Map<string, BlaxelProcess>>>();
const blaxelRoute: Route = async (account, call) => {
  const { method, url, headers, body } = call;
  const sent = headers.get("authorization");
  if (sent !== `Bearer ${account.key}`) return badKey(sent);
  if (headers.get("x-blaxel-workspace") !== "fake-workspace") return badKey(null);

  let files = blaxelFiles.get(account);
  if (!files) blaxelFiles.set(account, (files = new Map()));
  let processes = blaxelProcesses.get(account);
  if (!processes) blaxelProcesses.set(account, (processes = new Map()));
  const fsOf = (id: string) => {
    let fs = files.get(id);
    if (!fs) {
      fs = new Map();
      fs.set("/", { type: "directory", data: new Uint8Array(), mode: 0o755, modified: Date.now() });
      files.set(id, fs);
    }
    return fs;
  };
  const procsOf = (id: string) => {
    let procs = processes.get(id);
    if (!procs) processes.set(id, (procs = new Map()));
    return procs;
  };
  const cleanPath = (path: string) => posix.normalize(path.startsWith("/") ? path : `/${path}`);
  const makeParents = (fs: Map<string, { type: "file" | "directory"; data: Uint8Array; mode: number; modified: number }>, path: string) => {
    let current = "/";
    for (const part of path.split("/").filter(Boolean).slice(0, -1)) {
      current = joinPathForFake(current, part);
      if (!fs.has(current)) fs.set(current, { type: "directory", data: new Uint8Array(), mode: 0o755, modified: Date.now() });
    }
  };
  const joinPathForFake = (parent: string, name: string) => (parent === "/" ? `/${name}` : `${parent}/${name}`);

  const info = (vm: FakeVm) => {
    const request = vm.request as {
      metadata?: { name?: string; externalId?: string; labels?: Json };
      spec?: Json;
    };
    return {
      metadata: {
        name: vm.id,
        externalId: request.metadata?.externalId,
        labels: request.metadata?.labels ?? {},
        url: `https://sandbox-${vm.id}.blaxel.test`,
        createdAt: vm.createdAt,
      },
      spec: request.spec ?? {},
      state: vm.awake ? "RUNNING" : "STANDBY",
      status: "DEPLOYED",
    };
  };

  const dataMatch = /^sandbox-(.+)\.blaxel\.test$/.exec(url.host);
  if (dataMatch) {
    const id = dataMatch[1]!;
    const vm = account.vms.get(id);
    if (!vm) return missing();
    if (url.pathname === "/health") return new Response(null, { status: account.setupFails ? 500 : 200 });
    if (url.pathname === "/standby" && method === "POST") {
      vm.awake = false;
      return new Response(null, { status: 202 });
    }
    if (url.pathname === "/resume" && method === "POST") {
      vm.awake = true;
      return new Response(null, { status: 200 });
    }

    if (url.pathname === "/process" && method === "POST") {
      const command = String(body.command ?? "");
      const name = String(body.name ?? crypto.randomUUID());
      const chmod = /^chmod ([0-7]+) '([^']+)'$/.exec(command);
      if (chmod) {
        const file = fsOf(id).get(cleanPath(chmod[2]!));
        if (file) file.mode = Number.parseInt(chmod[1]!, 8);
      }
      let stdout = "";
      let stderr = "";
      const echo = /^echo(?: -n)? (.*?)(?: >&2)?$/.exec(command);
      if (echo) {
        const text = echo[1]!.replace(/^['"]|['"]$/g, "") + (command.startsWith("echo -n") ? "" : "\n");
        if (command.endsWith(">&2")) stderr = text;
        else stdout = text;
      }
      const exit = /(?:^|&&|;|\s)exit (\d+)$/.exec(command);
      const running = /^sleep \d+/.test(command);
      const fails = account.setupFails;
      const process = {
        status: running ? "running" : "completed",
        exitCode: fails ? 1 : exit ? Number(exit[1]) : chmod && !fsOf(id).get(cleanPath(chmod[2]!)) ? 1 : 0,
        stdout,
        stderr: fails ? "setup failed" : stderr,
      };
      procsOf(id).set(name, process);
      return Response.json({ ...body, name, pid: "7", ...process, logs: "" });
    }
    const processMatch = /^\/process\/([^/]+)(\/logs\/stream|\/wait|\/stdin|\/kill)?$/.exec(url.pathname);
    if (processMatch) {
      const name = decodeURIComponent(processMatch[1]!);
      const action = processMatch[2] ?? "";
      const process = procsOf(id).get(name);
      if (!process) return missing();
      if (action === "/logs/stream") {
        const events = [
          ...(process.stdout ? [{ type: "stdout", data: process.stdout }] : []),
          ...(process.stderr ? [{ type: "stderr", data: process.stderr }] : []),
        ];
        return new Response(`${events.map((event) => JSON.stringify(event)).join("\n")}\n`, { headers: { "content-type": "application/x-ndjson" } });
      }
      if (action === "/wait") {
        if (process.status === "running") {
          await new Promise<void>((resolve, reject) => {
            const timer = setTimeout(resolve, 500);
            call.request.signal.addEventListener(
              "abort",
              () => {
                clearTimeout(timer);
                reject(new DOMException("The operation was aborted.", "AbortError"));
              },
              { once: true },
            );
          });
        }
        return Response.json({ name, pid: "7", command: "", workingDir: "/", startedAt: new Date().toISOString(), completedAt: new Date().toISOString(), logs: "", ...process });
      }
      if (action === "/stdin") return new Response(null, { status: 200 });
      if (action === "/kill") {
        process.status = "killed";
        process.exitCode = 137;
        return new Response(null, { status: 200 });
      }
      return Response.json({ name, pid: "7", command: "", workingDir: "/", startedAt: new Date().toISOString(), completedAt: new Date().toISOString(), logs: "", ...process });
    }

    if (url.pathname.startsWith("/filesystem/")) {
      const path = cleanPath(decodeURIComponent(url.pathname.slice("/filesystem/".length)));
      const fs = fsOf(id);
      const entry = fs.get(path);
      if (method === "HEAD") {
        const responseHeaders = new Headers();
        if (entry) {
          responseHeaders.set("x-file-type", entry.type);
          responseHeaders.set("x-file-mode", (entry.mode & 0o7777).toString(8));
          responseHeaders.set("content-length", String(entry.type === "file" ? entry.data.length : 0));
          responseHeaders.set("last-modified", new Date(entry.modified).toUTCString());
        }
        return new Response(null, { status: 200, headers: responseHeaders });
      }
      if (!entry && method === "GET") return missing();
      if (method === "GET" && entry?.type === "file") {
        const range = /^bytes=(\d+)-(\d+)?$/.exec(headers.get("range") ?? "");
        const data = entry.data;
        if (range) {
          const start = Number(range[1]);
          const end = Math.min(data.length - 1, range[2] === undefined ? data.length - 1 : Number(range[2]));
          return new Response(data.subarray(start, end + 1), { status: 206 });
        }
        return new Response(data, { headers: { "content-type": "application/octet-stream" } });
      }
      if (method === "GET" && entry?.type === "directory") {
        const filesOut: Json[] = [];
        const directories: Json[] = [];
        for (const [candidate, child] of fs) {
          if (candidate === path || posix.dirname(candidate) !== path) continue;
          const row = { path: candidate, name: posix.basename(candidate) };
          if (child.type === "directory") directories.push(row);
          else {
            filesOut.push({
              ...row,
              size: child.data.length,
              permissions: `-${(child.mode & 0o777).toString(8).padStart(3, "0")}`,
              lastModified: new Date(child.modified).toISOString(),
              owner: "root",
              group: "root",
            });
          }
        }
        return Response.json({ path, name: posix.basename(path), files: filesOut, subdirectories: directories });
      }
      if (method === "PUT") {
        const type = headers.get("content-type") ?? "";
        if (type.includes("multipart/form-data")) {
          const form = await call.request.formData();
          const file = form.get("file");
          if (!(file instanceof Blob)) return refuse(400, "missing 'file' field in multipart form");
          const data = new Uint8Array(await file.arrayBuffer());
          const permissionsText = form.get("permissions");
          const mode = typeof permissionsText === "string" && permissionsText ? Number.parseInt(permissionsText, 8) : 0o644;
          makeParents(fs, path);
          const existed = fs.get(path);
          fs.set(path, { type: "file", data, mode: existed?.mode ?? mode, modified: Date.now() });
          return Response.json({ path, message: "Binary file uploaded successfully" });
        }
        if ((body as { isDirectory?: boolean }).isDirectory === true) {
          makeParents(fs, `${path}/`);
          fs.set(path, { type: "directory", data: new Uint8Array(), mode: 0o755, modified: Date.now() });
          return Response.json({ path, message: "Directory created successfully" });
        }
        return refuse(400, "Unsupported filesystem write.");
      }
      if (method === "DELETE") {
        if (!entry) return missing();
        const descendants = [...fs.keys()].filter((candidate) => candidate.startsWith(`${path}/`));
        if (entry.type === "directory" && descendants.length > 0 && url.searchParams.get("recursive") !== "true") return refuse(422, "Directory is not empty");
        fs.delete(path);
        for (const descendant of descendants) fs.delete(descendant);
        return Response.json({ message: "Deleted" });
      }
    }
    return missing();
  }

  const path = url.pathname.replace(/^\/v0/, "");
  if (path === "/locations") return Response.json([{ region: "us-pdx-1", displayName: "Portland, US" }]);
  if (path === "/sandboxes" && method === "POST") {
    if (account.refuseCreate) return Response.json({ code: account.refuseCreate === 429 ? "QUOTA_EXCEEDED" : "UNAVAILABLE", message: "No VM for you." }, { status: account.refuseCreate });
    const metadata = (body.metadata ?? {}) as { name?: string };
    const name = metadata.name;
    if (!name) return refuse(400, "A sandbox name is required.");
    const existing = account.vms.get(name);
    if (existing) {
      if (url.searchParams.get("createIfNotExist") === "true") return Response.json(info(existing));
      return Response.json({ code: "ALREADY_EXISTS", message: "The sandbox exists." }, { status: 409 });
    }
    const vm: FakeVm = { id: name, awake: true, request: body, createdAt: new Date().toISOString() };
    account.vms.set(name, vm);
    return Response.json(info(vm));
  }
  if (path === "/sandboxes" && method === "GET") {
    return Response.json({ data: [...account.vms.values()].map(info), meta: { hasMore: false, nextCursor: "" } });
  }
  const byExternal = /^\/sandboxes\/by-external-id\/([^/]+)$/.exec(path);
  if (byExternal && method === "GET") {
    const key = decodeURIComponent(byExternal[1]!);
    const vm = [...account.vms.values()].find((candidate) => (candidate.request.metadata as { externalId?: string } | undefined)?.externalId === key);
    return vm ? Response.json(info(vm)) : missing();
  }

  const previewMatch = /^\/sandboxes\/([^/]+)\/previews(?:\/([^/]+)(?:\/tokens)?)?$/.exec(path);
  if (previewMatch) {
    const vm = account.vms.get(decodeURIComponent(previewMatch[1]!));
    if (!vm) return missing();
    const previewName = previewMatch[2] ? decodeURIComponent(previewMatch[2]) : undefined;
    if (!previewName && method === "POST") {
      return Response.json({ metadata: { name: (body.metadata as { name?: string } | undefined)?.name, resourceName: vm.id }, spec: { ...(body.spec as Json), url: `https://preview-${vm.id}.blaxel.test` } });
    }
    if (!previewName) return missing();
    if (!url.pathname.endsWith("/tokens") && method === "GET") {
      return Response.json({ metadata: { name: previewName, resourceName: vm.id }, spec: { port: 3773, public: false, url: `https://preview-${vm.id}.blaxel.test` } });
    }
    if (url.pathname.endsWith("/tokens") && method === "GET") return Response.json([]);
    if (url.pathname.endsWith("/tokens") && method === "POST") {
      return Response.json({ metadata: { name: `token-${Date.now()}` }, spec: { token: "preview-token", expiresAt: new Date(Date.now() + 86_400_000).toISOString(), expired: false } });
    }
  }

  const sandboxMatch = /^\/sandboxes\/([^/]+)$/.exec(path);
  if (sandboxMatch) {
    const id = decodeURIComponent(sandboxMatch[1]!);
    const vm = account.vms.get(id);
    if (!vm) return missing();
    if (method === "DELETE") {
      account.vms.delete(id);
      files.delete(id);
      processes.delete(id);
      return Response.json(info(vm));
    }
    if (method === "GET") return Response.json(info(vm));
  }
  return missing();
};

const routes = { bead: e2bRoute, blaxel: blaxelRoute, daytona: daytonaRoute, e2b: e2bRoute, freestyle: freestyleRoute, railway: railwayRoute, superserve: superserveRoute };
export type FakedProvider = keyof typeof routes | "docker";

/** Points the global fetch at a new, empty account of this provider, until `restoreProviders`. */
export function fakeProvider(id: FakedProvider) {
  if (id === "docker") return fakeDocker();
  const account = new FakeAccount();
  const realFetch = globalThis.fetch;
  globalThis.fetch = (async (input: string | URL | Request, init?: RequestInit) => {
    const request = input instanceof Request ? new Request(input, init) : new Request(String(input), init);
    const text = await request.clone().text();
    const call = { method: request.method, url: new URL(request.url), headers: request.headers, body: text.startsWith("{") ? (JSON.parse(text) as Json) : {}, request };
    account.calls.push(call);
    const answer = await routes[id](account, call);
    return answer instanceof Response ? answer : Response.json(answer);
  }) as typeof fetch;
  restores.push(() => void (globalThis.fetch = realFetch));
  if (id === "railway") restores.push(fakeRailwayGuest(account));
  /** VM Bridge's driver on this account, with the right key unless told otherwise. */
  const open = (key: string = account.key, latest?: () => Record<string, string>): Driver =>
    providers[id].open({ values: id === "railway" ? { token: key, environmentId: "env-1" } : id === "blaxel" ? { apiKey: key, workspace: "fake-workspace" } : { apiKey: key }, latest });
  return { account, open };
}

export function restoreProviders() {
  for (const restore of restores.splice(0).reverse()) restore();
}
