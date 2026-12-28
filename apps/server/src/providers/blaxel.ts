import { SandboxError, type ErrorCode } from "@opencoredev/sandbox-sdk";
import {
  createHttpClient,
  type ExecInput,
  type ExecResult,
  type FailedRequest,
  type Fetch,
  type FileInfo,
  type HttpClient,
  type HttpFailure,
  type OutputChunk,
  type Provider,
  type SandboxInfo,
} from "@opencoredev/sandbox-sdk/provider";
import type { SelectOption } from "@vmbridge/contracts";
import { sleep } from "../runtime.ts";
import { sdkDriver } from "./sdk.ts";
import { regionField, required, shape, type MachineInfo, type ProviderDefinition } from "./types.ts";

/**
 * Blaxel over its workspace control plane and each sandbox's process/filesystem data plane.
 *
 * Standby is a memory snapshot, so VM Bridge sleep is pause/resume rather than checkpoint/restore. The writable
 * filesystem is memory-backed on Blaxel, which is why this provider is experimental until real T3 workloads prove
 * that large installs do not exhaust the sandbox. Snapshots, volumes, archive, resize and terminals are out of scope;
 * host firewalling is configured for validation but not advertised until live enforcement is proven.
 */

export const blaxelRates = {
  /** Blaxel charges active sandboxes per allocated GB-second ($0.0000115). */
  gibHour: 0.0414,
  /** Standby snapshot storage is usage-based; Blaxel does not report the retained size. */
  standbyStorageGibMonth: 0.2,
} as const;

interface BlaxelSandbox {
  metadata?: {
    name?: string;
    externalId?: string;
    labels?: Record<string, string>;
    url?: string;
    createdAt?: string;
  };
  spec?: {
    region?: string;
    runtime?: {
      image?: string;
      memory?: number;
      generation?: string;
    };
    network?: {
      firewall?: { rulesets?: string[] };
      proxy?: { allowedDomains?: string[] };
    };
  };
  state?: string;
  status?: string;
}

interface BlaxelProcess {
  name: string;
  status: string;
  exitCode: number;
  stdout?: string;
  stderr?: string;
}

interface BlaxelPreview {
  metadata?: { name?: string; resourceName?: string };
  spec?: { port?: number; public?: boolean; url?: string };
}

interface BlaxelPreviewToken {
  metadata?: { name?: string };
  spec?: { token?: string; expiresAt?: string; expired?: boolean };
}

interface BlaxelLocation {
  name?: string;
  region?: string;
  location?: string;
  displayName?: string;
  country?: string;
  status?: string;
}

export interface BlaxelOptions {
  apiKey: string | (() => string);
  workspace: string | (() => string);
  region?: string;
  image?: string;
  controlPlaneUrl?: string;
  runUrl?: string;
  fetch?: Fetch;
  requestTimeoutMs?: number;
}

// Debian/glibc rather than blaxel/base-image (Alpine/musl): the T3 runtime refuses musl.
const defaultImage = "blaxel/node-slim:latest";
const controlPlane = "https://api.blaxel.ai/v0";
const apiVersion = "2026-09-22";
const tokenPattern = /(?:bl|blaxel)_[A-Za-z0-9_-]{12,}/g;
const truncationMarker = "[... truncated, see the process log file for the full output ...]\n";
const terminalProcesses = new Set(["completed", "failed", "killed", "stopped"]);
const terminalSandboxes = new Set(["DELETING", "TERMINATED", "FAILED", "DEACTIVATED", "DEACTIVATING"]);
const buildingSandboxes = new Set(["BUILDING", "BUILT", "UPLOADING", "DEPLOYING", "UNARCHIVING"]);
const encoder = new TextEncoder();

const fail = (message: string, code: ErrorCode = "provider", sandboxId?: string) =>
  new SandboxError(`blaxel: ${message}`, { code, provider: "blaxel", sandboxId });

class BlaxelProblem extends Error {
  constructor(
    readonly status: number,
    readonly code: string | undefined,
  ) {
    super(`HTTP ${status}${code ? ` ${code}` : ""}`);
    this.name = "BlaxelProblem";
  }
}

function problemOf(error: unknown): BlaxelProblem | undefined {
  if (!(error instanceof SandboxError)) return undefined;
  let cause: unknown = error.cause;
  while (cause instanceof Error) {
    if (cause instanceof BlaxelProblem) return cause;
    cause = cause.cause;
  }
  return undefined;
}

function mapHttpError(failure: HttpFailure, request: FailedRequest): ErrorCode | undefined {
  if (failure.kind !== "status") return undefined;
  const body = failure.body as { code?: string; error?: string; message?: string } | null | undefined;
  const code = `${body?.code ?? ""} ${body?.error ?? ""} ${body?.message ?? ""}`;
  if ((request.method === "POST" || request.method === "PATCH") && failure.status >= 500) return "outcome_unknown";
  if (failure.status === 402 || failure.status === 429 || /quota|limit|insufficient|billing/i.test(code)) return "quota";
  if (failure.status === 409) return "invalid_argument";
  if (failure.status === 404 && request.operation.includes("/filesystem/")) return "file_not_found";
  return undefined;
}

function causeHttp(failure: HttpFailure): Error | undefined {
  if (failure.kind !== "status") return undefined;
  const body = failure.body as { code?: string } | null | undefined;
  return new BlaxelProblem(failure.status, typeof body?.code === "string" ? body.code : undefined);
}

function sandboxState(sandbox: BlaxelSandbox): SandboxInfo["state"] {
  if (sandbox.state === "RUNNING") return "running";
  if (sandbox.state === "STANDBY") return "paused";
  const status = sandbox.status ?? "";
  if (status === "ARCHIVING" || status === "UNARCHIVING") return "paused";
  if (status === "ARCHIVED") return "stopped";
  if (terminalSandboxes.has(status)) return "stopped";
  // Build/deploy states are still becoming usable. The create path waits for readiness, while treating them as
  // running here avoids deleting a slow-starting sandbox as if it were already gone.
  if (buildingSandboxes.has(status) || status === "DEPLOYED") return "running";
  return "running";
}

function toSandboxInfo(sandbox: BlaxelSandbox): SandboxInfo {
  const metadata = sandbox.metadata ?? {};
  const parsed = metadata.createdAt ? Date.parse(metadata.createdAt) : Number.NaN;
  const labels = { ...(metadata.labels ?? {}) };
  const base = {
    id: metadata.name ?? "",
    labels,
    state: sandboxState(sandbox),
    createdAt: Number.isFinite(parsed) ? parsed : 0,
  };
  return metadata.externalId === undefined ? base : { ...base, key: metadata.externalId };
}

function fnv1a(text: string, seed: number) {
  let hash = seed;
  for (let index = 0; index < text.length; index++) {
    hash ^= text.charCodeAt(index);
    hash = Math.imul(hash, 0x01000193);
  }
  return (hash >>> 0).toString(16).padStart(8, "0");
}

function sandboxName(key: string | undefined) {
  if (!key) return `vb-${crypto.randomUUID().replaceAll("-", "").slice(0, 16)}`;
  // Trimming before the length limit is not enough: the cut itself can end on a hyphen, and Blaxel
  // rejects a double hyphen when the hash separator is appended.
  const readable = key.toLowerCase().replace(/[^a-z0-9]+/g, "-").slice(0, 26).replace(/^-+|-+$/g, "") || "vm";
  return `vb-${readable}-${fnv1a(key, 0x811c9dc5)}${fnv1a(key, 0x811c9dc5 ^ 0x9e3779b9)}`.slice(0, 49);
}

function joinPath(parent: string, name: string) {
  if (parent === "/") return `/${name}`;
  return `${parent.replace(/\/+$/, "")}/${name}`;
}

function decodeChunk(data: string, encoding: string | undefined, textDecoder: TextDecoder) {
  if (encoding !== "base64") return data;
  const binary = atob(data);
  const bytes = new Uint8Array(binary.length);
  for (let index = 0; index < binary.length; index++) bytes[index] = binary.charCodeAt(index);
  return textDecoder.decode(bytes, { stream: true });
}

function parseNdjsonEvents(
  chunk: string,
  flush: boolean,
  pending: string,
  seen: { output: boolean },
  decoders: Record<"stdout" | "stderr", TextDecoder>,
  onChunk: (chunk: OutputChunk) => void,
): string {
  const text = pending + chunk;
  const lines = text.split("\n");
  const rest = flush ? "" : (lines.pop() ?? "");
  const count = flush ? lines.length : lines.length;
  for (let index = 0; index < count; index++) {
    const line = lines[index]!;
    if (!line.trim()) continue;
    let event: { type?: string; data?: string; encoding?: string };
    try {
      event = JSON.parse(line) as typeof event;
    } catch {
      throw fail("the process output stream returned invalid NDJSON", "provider");
    }
    if (event.type === "stdout" || event.type === "stderr") {
      seen.output = true;
      onChunk({ stream: event.type, text: decodeChunk(event.data ?? "", event.encoding, decoders[event.type]) });
    } else if (event.type === "error") {
      throw fail(`the process output stream failed: ${event.data ?? "unknown error"}`, "provider");
    } else if (event.type === "truncated") {
      throw fail("the process output stream dropped output before it was read", "provider");
    } else if (event.type !== "keepalive" && event.type !== "restart") {
      throw fail(`the process output stream returned an unknown record type: ${event.type}`, "provider");
    }
  }
  return rest;
}

/** Blaxel as a sandbox-sdk Provider. */
export function blaxel(options: BlaxelOptions): Provider<unknown, "size" | "pause" | "network-policy"> & {
  readonly api: HttpClient<"control" | "data">;
  machine(id: string): Promise<MachineInfo>;
  reachableHosts(id: string): Promise<string[] | null>;
  verify(): Promise<void>;
  regions(): Promise<SelectOption[]>;
} {
  const controlRoot = (options.controlPlaneUrl ?? controlPlane).replace(/\/+$/, "");
  const runRoot = options.runUrl?.replace(/\/+$/, "");
  const image = options.image ?? defaultImage;
  const requestTimeoutMs = options.requestTimeoutMs ?? 60_000;
  const seenKeys = new Set<string>();
  const previewSecrets = new Set<string>();
  const readKeyRaw = () => {
    const value = (typeof options.apiKey === "function" ? options.apiKey() : options.apiKey).trim();
    if (value) seenKeys.add(value);
    return value;
  };
  readKeyRaw();
  const requireKey = (sandboxId?: string) => {
    const key = readKeyRaw();
    if (!key) throw fail("Add a Blaxel API key in Accounts.", "auth", sandboxId);
    return key;
  };
  const workspace = () => {
    const value = (typeof options.workspace === "function" ? options.workspace() : options.workspace).trim();
    if (!value) throw fail("Add a Blaxel workspace in Accounts.", "auth");
    return value;
  };
  const secrets = () => {
    readKeyRaw();
    return [...seenKeys, ...previewSecrets];
  };

  const sandboxUrls = new Map<string, string>();
  let http!: HttpClient<"control" | "data">;

  async function remember(sandbox: BlaxelSandbox) {
    const id = sandbox.metadata?.name;
    const url = sandbox.metadata?.url;
    if (id && url) sandboxUrls.set(id, url.replace(/\/+$/, ""));
  }

  async function readControl(id: string): Promise<BlaxelSandbox> {
    const sandbox = await json<BlaxelSandbox>({ method: "GET", path: `/sandboxes/${encodeURIComponent(id)}`, sandboxId: id });
    await remember(sandbox);
    return sandbox;
  }

  async function dataUrl(sandboxId?: string) {
    if (!sandboxId) {
      if (runRoot) return `${runRoot}/${workspace()}`;
      throw fail("a sandbox ID is needed for a sandbox data-plane request", "invalid_argument");
    }
    const cached = sandboxUrls.get(sandboxId);
    if (cached) return cached;
    const sandbox = await readControl(sandboxId);
    const url = sandbox.metadata?.url;
    if (url) return url.replace(/\/+$/, "");
    if (runRoot) return `${runRoot}/${workspace()}/sandboxes/${sandboxId}`;
    // Blaxel's docs explicitly say not to guess workload URLs or use run.blaxel.ai; metadata.url is canonical.
    throw fail(`sandbox ${sandboxId} did not report its data-plane URL`, "provider", sandboxId);
  }

  http = createHttpClient<"control" | "data">({
    provider: "blaxel",
    label: "blaxel",
    planes: {
      control: {
        baseUrl: controlRoot,
        auth: () => ({ authorization: `Bearer ${requireKey()}`, "x-blaxel-workspace": workspace() }),
        headers: { "blaxel-version": apiVersion },
        redirectWrites: false,
      },
      data: {
        baseUrl: async ({ sandboxId }) => dataUrl(sandboxId),
        auth: () => ({ authorization: `Bearer ${requireKey()}`, "x-blaxel-workspace": workspace() }),
        headers: { "blaxel-version": apiVersion },
        redirectWrites: false,
      },
    },
    defaultPlane: "control",
    fetch: options.fetch,
    timeoutMs: requestTimeoutMs,
    secrets,
    credentialPatterns: [tokenPattern],
    authHint: "Set a Blaxel API key and workspace in Accounts.",
    mapError: mapHttpError,
    cause: causeHttp,
  });

  const json = async <T>(request: Parameters<typeof http.json>[0]): Promise<T> => (await http.json(request)) as unknown as T;
  const dataJson = async <T>(request: Parameters<typeof http.json>[0]): Promise<T> => json<T>({ ...request, plane: "data" });

  async function waitDeploy(sandbox: BlaxelSandbox, deadline: number, signal?: AbortSignal): Promise<BlaxelSandbox> {
    const id = sandbox.metadata?.name;
    if (!id) throw fail("the create response did not name the sandbox", "provider");
    for (;;) {
      signal?.throwIfAborted();
      await remember(sandbox);
      if (sandbox.status === "DEPLOYED" || sandbox.state === "RUNNING") return sandbox;
      if (terminalSandboxes.has(sandbox.status ?? "")) throw fail(`the sandbox entered ${sandbox.status}`, "provider", id);
      if (Date.now() >= deadline) throw fail("the sandbox did not become ready in time", "timeout", id);
      await sleep(1_000);
      try {
        sandbox = await readControl(id);
      } catch (error) {
        const retry = error instanceof SandboxError && ["not_found", "unavailable", "outcome_unknown", "timeout"].includes(error.code) && Date.now() < deadline;
        if (!retry) throw error;
      }
    }
  }

  async function cleanupCreate(id: string) {
    try {
      await json({ method: "DELETE", path: `/sandboxes/${encodeURIComponent(id)}`, sandboxId: id, timeoutMs: 10_000 });
    } catch {
      // Best effort: fleet reports the original create failure.
    }
  }

  async function createOne(input: Parameters<Provider["create"]>[0], name: string): Promise<{ sandbox: BlaxelSandbox; owned: boolean }> {
    const key = input.key;
    for (const secretName of input.secretNames ?? []) {
      const value = input.env?.[secretName];
      if (value) seenKeys.add(value);
    }
    if (key && !/^[A-Za-z0-9-]{1,64}$/.test(key)) throw fail("Blaxel external IDs are limited to 64 alphanumeric or dash characters.", "invalid_argument");
    const namedMemory = { small: 8192, medium: 16384, large: 32768 } as const;
    const memoryMb = typeof input.size === "object" ? input.size.memoryMb : input.size ? namedMemory[input.size] : undefined;
    if (typeof input.size === "object" && input.size.diskGb !== undefined) {
      throw fail("Blaxel storage is memory-backed and cannot be sized independently.", "unsupported");
    }
    if (typeof input.size === "object" && input.size.cpu * 2048 !== input.size.memoryMb) {
      throw fail("Blaxel CPU allocation is fixed at one core per 2048 MB of memory.", "unsupported");
    }
    if (memoryMb !== undefined && (!Number.isSafeInteger(memoryMb) || memoryMb < 512 || memoryMb % 512 !== 0)) {
      throw fail("Blaxel memory must be a positive multiple of 512 MB.", "invalid_argument");
    }
    const label = "[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?";
    const hostname = new RegExp(`^(?:\\*\\.)?${label}(?:\\.${label})*$`);
    const allowedHosts = typeof input.network === "object" ? input.network.allow.map((host) => host.toLowerCase()) : [];
    if (allowedHosts.some((host) => host.length > 253 || !hostname.test(host))) {
      throw fail("Blaxel network allow entries must be DNS hostnames or *.suffix wildcards.", "invalid_argument");
    }
    const network = input.network && input.network !== "all"
      ? {
          firewall: { rulesets: ["proxy"] },
          proxy: {
            routing: [],
            // A syntactically valid reserved name keeps an empty allowlist from becoming unrestricted if the
            // service treats [] as unset.
            allowedDomains: input.network === "none" || allowedHosts.length === 0 ? ["restricted.invalid"] : allowedHosts,
          },
        }
      : undefined;
    const env = { ...(input.env ?? {}) };
    // Node 24 can use the proxy Blaxel injects, but only when asked. Git, curl, pip and Python already honor it.
    if (network && env.NODE_USE_ENV_PROXY === undefined) env.NODE_USE_ENV_PROXY = "1";
    const body = {
      metadata: {
        name,
        ...(key === undefined ? {} : { externalId: key }),
        labels: input.labels,
      },
      spec: {
        ...(options.region ? { region: options.region } : {}),
        runtime: {
          image,
          generation: "mk3",
          ...(memoryMb ? { memory: memoryMb } : {}),
          ports: (input.ports ?? []).map((target) => ({ target, protocol: "HTTP" })),
          envs: Object.entries(env).map(([name, value]) => ({
            name,
            value,
            secret: input.secretNames?.includes(name) === true,
          })),
        },
        ...(network ? { network } : {}),
      },
    };
    if (input.from !== undefined) throw fail("Blaxel snapshots are private preview and are not supported by this provider.", "unsupported");
    if (input.timeoutMs !== undefined) throw fail("Blaxel lifetime limits are not configured by this experimental provider.", "unsupported");
    if (input.idleTimeoutMs !== undefined) throw fail("Blaxel standby timing is managed by the platform.", "unsupported");
    // VM Bridge deliberately does not set a TTL. Creation readiness is a local wait only; the caller's signal cancels it.
    const timeoutMs = 300_000;
    const deadline = Date.now() + timeoutMs;
    const preflightStarted = Date.now();
    let existedBefore = false;
    try {
      const before = await readControl(name);
      // createIfNotExist reuses a name whose failed or terminated holder is gone; that replacement is ours to roll back.
      existedBefore = !terminalSandboxes.has(before.status ?? "");
    } catch (error) {
      if (!(error instanceof SandboxError) || error.code !== "not_found") throw error;
    }
    let sandbox: BlaxelSandbox | undefined;
    try {
      sandbox = await json<BlaxelSandbox>({
        method: "POST",
        path: "/sandboxes",
        query: { createIfNotExist: true },
        body,
        timeoutMs: Math.min(55_000, timeoutMs),
        signal: input.signal,
        detail: "message",
      });
    } catch (error) {
      input.signal?.throwIfAborted();
      const problem = problemOf(error);
      // CloudFront can answer 504 while the control plane keeps deploying for up to five minutes. The record is
      // deterministic, so poll it instead of treating creation as failed.
      if (problem?.status !== 504) {
        if (problem || !(error instanceof SandboxError) || error.code !== "outcome_unknown") throw error;
      }
    }
    if (!sandbox?.metadata?.name) {
      while (Date.now() < deadline) {
        input.signal?.throwIfAborted();
        try {
          sandbox = await readControl(name);
          break;
        } catch (error) {
          if (!(error instanceof SandboxError) || error.code !== "not_found") throw error;
          await sleep(1_000);
        }
      }
    }
    if (!sandbox?.metadata?.name) throw fail("the sandbox did not appear after creation timed out at the edge", "timeout");
    const createdAt = Date.parse(sandbox.metadata.createdAt ?? "");
    // createIfNotExist intentionally adopts an existing deterministic name. Only a resource this call can prove
    // was created now is safe to roll back; deleting an adopted sandbox could destroy another user's VM.
    const owned = !existedBefore && Number.isFinite(createdAt) && createdAt >= preflightStarted - 10_000;
    try {
      return { sandbox: await waitDeploy(sandbox, deadline, input.signal), owned };
    } catch (error) {
      if (owned) await cleanupCreate(name);
      throw error;
    }
  }

  async function processInfo(id: string, name: string, signal?: AbortSignal) {
    return dataJson<BlaxelProcess>({
      method: "GET",
      path: `/process/${encodeURIComponent(name)}`,
      sandboxId: id,
      signal,
    });
  }

  async function startProcess(id: string, input: ExecInput, name: string, stop: AbortSignal): Promise<BlaxelProcess> {
    const timed = Number.isFinite(input.timeoutMs) && input.timeoutMs > 0;
    const remoteTimeout = timed ? Math.ceil(input.timeoutMs / 1000) + 60 : 0;
    const request = {
      method: "POST",
      path: "/process",
      body: {
        command: input.command,
        workingDir: input.cwd,
        env: input.env,
        name,
        stdin: input.stdin !== undefined,
        timeout: remoteTimeout,
        keepAlive: true,
        waitForCompletion: false,
      },
      sandboxId: id,
      signal: stop,
      timeoutMs: 30_000,
    } satisfies Parameters<typeof dataJson>[0];
    try {
      return await dataJson<BlaxelProcess>(request);
    } catch (error) {
      const uncertain = error instanceof SandboxError && (["outcome_unknown", "timeout", "unavailable"].includes(error.code) || (stop.aborted && error.code === "aborted"));
      if (!uncertain) throw error;
      // The process name is unique. If the edge lost the answer after the guest accepted it, the process
      // itself is the reconciliation record; never blindly run the command a second time.
      const deadline = Date.now() + 10_000;
      while (Date.now() < deadline && !stop.aborted) {
        await sleep(500);
        try {
          return await processInfo(id, name, stop);
        } catch (lookup) {
          if (!(lookup instanceof SandboxError) || lookup.code !== "not_found") throw lookup;
        }
      }
      throw error;
    }
  }

  async function waitProcess(id: string, name: string, stop: AbortSignal): Promise<BlaxelProcess> {
    for (;;) {
      if (stop.aborted) throw fail("the command timed out or was aborted", "timeout", id);
      try {
        const process = await dataJson<BlaxelProcess>({
          method: "GET",
          path: `/process/${encodeURIComponent(name)}/wait`,
          query: { timeout: 60 },
          sandboxId: id,
          timeoutMs: 70_000,
          signal: stop,
        });
        if (terminalProcesses.has(process.status)) return process;
      } catch (error) {
        if (stop.aborted) throw fail("the command timed out or was aborted", "timeout", id);
        // Waiting is idempotent and the unique process name is its reconciliation record. A dropped long poll,
        // or the edge restarting the sandbox, must not abandon a command that is still knowable.
        if (error instanceof SandboxError && ["unavailable", "outcome_unknown", "timeout"].includes(error.code)) {
          await sleep(1_000);
          continue;
        }
        throw error;
      }
    }
  }

  async function streamProcessOutput(id: string, name: string, input: ExecInput, stop: AbortSignal) {
    const seen = { output: false };
    const decoders = { stdout: new TextDecoder(), stderr: new TextDecoder() };
    let pending = "";
    try {
      const response = await http.stream({
        method: "GET",
        plane: "data",
        path: `/process/${encodeURIComponent(name)}/logs/stream`,
        headers: { accept: "application/x-ndjson" },
        sandboxId: id,
        startupTimeoutMs: 30_000,
        idleTimeoutMs: 45_000,
        signal: stop,
      });
      if (!response.body) throw fail("the process output stream had no body", "provider", id);
      const reader = response.body.getReader();
      const streamDecoder = new TextDecoder();
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        pending = parseNdjsonEvents(streamDecoder.decode(value, { stream: true }), false, pending, seen, decoders, input.onChunk);
      }
      pending = parseNdjsonEvents(streamDecoder.decode(), true, pending, seen, decoders, input.onChunk);
      for (const stream of ["stdout", "stderr"] as const) {
        const rest = decoders[stream].decode();
        if (rest) {
          seen.output = true;
          input.onChunk({ stream, text: rest });
        }
      }
    } catch (error) {
      if (stop.aborted) return seen;
      // If attaching raced the process's retention window, finished output is still available as a snapshot.
      if (!seen.output && error instanceof SandboxError && error.code === "not_found") return seen;
      throw error;
    }
    return seen;
  }

  async function writeStdin(id: string, name: string, input: ExecInput, stop: AbortSignal) {
    if (input.stdin === undefined) return;
    const bytes = encoder.encode(input.stdin);
    const chunkSize = 1024 * 1024;
    try {
      for (let offset = 0; offset < bytes.length; offset += chunkSize) {
        if (stop.aborted) return;
        await http.request({
          method: "POST",
          plane: "data",
          path: `/process/${encodeURIComponent(name)}/stdin`,
          body: bytes.subarray(offset, Math.min(bytes.length, offset + chunkSize)),
          headers: { "content-type": "application/octet-stream" },
          sandboxId: id,
          signal: stop,
        });
      }
    } finally {
      if (!stop.aborted) {
        await http.cleanup({
          method: "DELETE",
          plane: "data",
          path: `/process/${encodeURIComponent(name)}/stdin`,
          sandboxId: id,
        });
      }
    }
  }

  async function killProcess(id: string, name: string) {
    await Promise.allSettled([
      http.cleanup({ method: "DELETE", plane: "data", path: `/process/${encodeURIComponent(name)}/kill`, sandboxId: id }),
      http.cleanup({ method: "DELETE", plane: "data", path: `/process/${encodeURIComponent(name)}/stdin`, sandboxId: id }),
    ]);
  }

  async function waitForDataPlane(id: string, timeoutMs: number, signal?: AbortSignal) {
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      signal?.throwIfAborted();
      try {
        await http.request({ method: "GET", plane: "data", path: "/health", sandboxId: id, timeoutMs: 10_000, signal });
        return;
      } catch (error) {
        signal?.throwIfAborted();
        const problem = problemOf(error);
        const starting =
          error instanceof SandboxError &&
          (problem?.status === undefined ? ["unavailable", "outcome_unknown", "timeout"].includes(error.code) : [502, 503, 504].includes(problem.status));
        if (!starting || Date.now() >= deadline) throw error;
        await sleep(1_000);
      }
    }
  }

  async function standby(id: string) {
    if ((await readControl(id)).state === "STANDBY") return;
    let force = false;
    const requestStandby = async () => {
      for (let attempt = 0; ; attempt++) {
        try {
          await http.request({ method: "POST", plane: "data", path: "/standby", query: { force }, sandboxId: id, timeoutMs: 15_000 });
          return;
        } catch (error) {
          const status = problemOf(error)?.status;
          if (status === 409 && !force) {
            // An explicit VM Bridge sleep outranks a process's scale-to-zero hold; the hold returns on resume.
            force = true;
            continue;
          }
          if (status === 503 && attempt < 5) {
            await sleep(500 * (attempt + 1));
            continue;
          }
          if (status === 501) throw fail("Blaxel standby is not supported in this environment", "unsupported", id);
          throw error;
        }
      }
    };

    // A 202 is only acceptance by sandbox-api. The host can silently drop a request during its short rate,
    // age and backoff windows, so issue it again while the control plane still says the sandbox is running.
    let lastRequest = 0;
    const deadline = Date.now() + 120_000;
    while (Date.now() < deadline) {
      if (Date.now() - lastRequest >= 7_000) {
        try {
          await requestStandby();
        } catch (error) {
          const status = problemOf(error)?.status;
          if (status === 400 || status === 401 || status === 403 || status === 404) throw error;
          if (error instanceof SandboxError && ["auth", "invalid_argument", "not_found", "unsupported"].includes(error.code)) throw error;
          // A standby already freezing the sandbox makes its data plane unavailable before the control plane
          // has caught up. That is indistinguishable from a dropped request, so the poll decides.
        }
        lastRequest = Date.now();
      }
      const sandbox = await readControl(id);
      if (sandbox.state === "STANDBY") return;
      if (terminalSandboxes.has(sandbox.status ?? "")) throw fail(`the sandbox entered ${sandbox.status} while pausing`, "provider", id);
      await sleep(1_000);
    }
    throw fail("the sandbox did not enter standby in time", "timeout", id);
  }

  async function resume(id: string) {
    const running = (await readControl(id)).state === "RUNNING";
    if (!running) {
      try {
        await http.request({ method: "POST", plane: "data", path: "/resume", sandboxId: id, timeoutMs: 30_000 });
      } catch (error) {
        // Every sandbox data-plane request is itself a wake request. A timeout or edge failure can therefore
        // mean the wake is still in progress, not that it never started; fatal rejections are the exception.
        const problem = problemOf(error);
        if (problem?.status !== undefined && [400, 401, 403, 404, 501].includes(problem.status)) throw error;
        if (error instanceof SandboxError && !["unavailable", "outcome_unknown", "timeout", "aborted"].includes(error.code)) throw error;
      }
    }

    // /resume means the platform accepted the wake, not that the sandbox API is serving yet. VM Bridge starts
    // setup immediately after wake, so turn edge cold-start responses into the wait rather than a failed exec.
    // The control plane can also say RUNNING before a cold data plane is ready, so confirm even then.
    await waitForDataPlane(id, 90_000);
  }

  const filePath = (path: string) => `/filesystem/${encodeURIComponent(path)}`;

  const provider: Provider<unknown, "size" | "pause" | "network-policy"> & {
    readonly api: HttpClient<"control" | "data">;
    machine(id: string): Promise<MachineInfo>;
    reachableHosts(id: string): Promise<string[] | null>;
    verify(): Promise<void>;
    regions(): Promise<SelectOption[]>;
  } = {
    name: "blaxel",
    keyMode: "exact",
    procActivity: true,
    capabilities: new Set(["size", "pause", "network-policy"]),
    api: http,

    async create(input) {
      const name = sandboxName(input.key);
      const created = await createOne(input, name);
      const sandbox = created.sandbox;
      const existingKey = sandbox.metadata?.externalId;
      if (input.key !== undefined && existingKey !== input.key) {
        throw fail("the sandbox name belongs to a different external ID", "invalid_argument", name);
      }
      await remember(sandbox);
      const id = sandbox.metadata?.name ?? name;
      try {
        await waitForDataPlane(id, 60_000, input.signal);
        // Blaxel images use /blaxel as their home and do not create the SDK's portable workspace.
        await http.request({
          method: "PUT",
          plane: "data",
          path: filePath("/workspace"),
          body: { isDirectory: true },
          sandboxId: id,
          signal: input.signal,
        });
      } catch (error) {
        if (created.owned) await cleanupCreate(id);
        throw error;
      }
      return toSandboxInfo({ ...sandbox, metadata: { ...sandbox.metadata, name: id } });
    },

    async find(key, findOptions) {
      try {
        const sandbox = await json<BlaxelSandbox>({
          method: "GET",
          path: `/sandboxes/by-external-id/${encodeURIComponent(key)}`,
          signal: findOptions?.signal,
        });
        await remember(sandbox);
        if (terminalSandboxes.has(sandbox.status ?? "")) return undefined;
        return toSandboxInfo(sandbox);
      } catch (error) {
        if (error instanceof SandboxError && error.code === "not_found") return undefined;
        throw error;
      }
    },

    async connect(id) {
      const sandbox = await readControl(id);
      // Blaxel deletion is asynchronous and a DELETING/TERMINATED record can remain visible briefly. VM Bridge
      // treats those records as gone, both for exact-key reuse and for the SDK's immediate post-delete connect check.
      if (terminalSandboxes.has(sandbox.status ?? "")) throw fail(`sandbox ${id} is gone`, "not_found", id);
      return toSandboxInfo(sandbox);
    },

    async list(labels) {
      const out: SandboxInfo[] = [];
      let cursor: string | undefined;
      for (;;) {
        const page = await json<BlaxelSandbox[] | { data?: BlaxelSandbox[]; meta?: { hasMore?: boolean; nextCursor?: string } }>({
          method: "GET",
          path: "/sandboxes",
          query: { limit: 200, ...(cursor ? { cursor } : {}) },
        });
        const items = Array.isArray(page) ? page : (page.data ?? []);
        for (const sandbox of items) {
          await remember(sandbox);
          if (terminalSandboxes.has(sandbox.status ?? "")) continue;
          const info = toSandboxInfo(sandbox);
          if (Object.entries(labels).every(([name, value]) => sandbox.metadata?.labels?.[name] === value)) out.push(info);
        }
        const meta = Array.isArray(page) ? undefined : page.meta;
        if (!meta?.hasMore || !meta.nextCursor) return out;
        cursor = meta.nextCursor;
      }
    },

    async destroy(id) {
      try {
        await json({ method: "DELETE", path: `/sandboxes/${encodeURIComponent(id)}`, sandboxId: id });
      } catch (error) {
        if (!(error instanceof SandboxError) || error.code !== "not_found") throw error;
      }
      sandboxUrls.delete(id);
    },

    async exec(id, input): Promise<ExecResult> {
      const stop = new AbortController();
      const onAbort = () => stop.abort();
      input.signal?.addEventListener("abort", onAbort, { once: true });
      if (input.signal?.aborted) stop.abort();
      const timed = Number.isFinite(input.timeoutMs) && input.timeoutMs > 0;
      const timer = timed ? setTimeout(() => stop.abort(), input.timeoutMs) : undefined;
      const name = `vmbridge-exec-${crypto.randomUUID()}`;
      let processName = name;
      try {
        const process = await startProcess(id, input, name, stop.signal);
        processName = process.name || name;
        const output = streamProcessOutput(id, processName, input, stop.signal);
        output.catch(() => {});
        const stdin = writeStdin(id, processName, input, stop.signal).catch(async (error) => {
          // A command may legitimately finish before its input is written; a fixed stdin pipe is not a failure then.
          if (problemOf(error)?.status === 409) {
            const process = await processInfo(id, processName);
            if (terminalProcesses.has(process.status)) return undefined;
          }
          throw error;
        });
        const result = await waitProcess(id, processName, stop.signal);
        await stdin;
        const streamed = await output;
        if (!streamed.output) {
          // Finished-process fields are a fallback for a log stream that raced teardown. They are bounded tails,
          // so a truncation marker means exact output is unavailable rather than merely incomplete-looking.
          if (result.stdout?.startsWith(truncationMarker) || result.stderr?.startsWith(truncationMarker)) {
            throw fail("exact process output was larger than the guest fallback buffer", "provider", id);
          }
          if (result.stdout) input.onChunk({ stream: "stdout", text: result.stdout });
          if (result.stderr) input.onChunk({ stream: "stderr", text: result.stderr });
        }
        return { exitCode: result.exitCode >= 0 ? result.exitCode : null, timedOut: false };
      } catch (error) {
        if (stop.signal.aborted) {
          // The unique name is known even when the start response was lost; a 404 here only proves it never began.
          await killProcess(id, processName);
          return { exitCode: null, timedOut: true };
        }
        throw error;
      } finally {
        if (timer) clearTimeout(timer);
        input.signal?.removeEventListener("abort", onAbort);
        stop.abort();
      }
    },

    files: {
      writeCreatesParents: true,

      async read(id, path) {
        const response = await http.request({
          method: "GET",
          plane: "data",
          path: filePath(path),
          query: { download: true },
          headers: { accept: "application/octet-stream" },
          sandboxId: id,
          maxBytes: 128 * 1024 * 1024,
        });
        return new Uint8Array(response.body);
      },

      async readRange(id, path, { offset, length }) {
        if (length === 0) {
          await provider.files.stat(id, path);
          return new Uint8Array();
        }
        const response = await http.request({
          method: "GET",
          plane: "data",
          path: filePath(path),
          headers: { accept: "application/octet-stream", range: `bytes=${offset}-${offset + length - 1}` },
          sandboxId: id,
          maxBytes: length + 1,
        });
        if (response.status !== 206) throw fail("the filesystem did not honor the requested range", "provider", id);
        const bytes = new Uint8Array(response.body);
        if (bytes.length > length) throw fail("the filesystem returned more than the requested range", "provider", id);
        return bytes;
      },

      async write(id, path, data, writeOptions) {
        const form = new FormData();
        form.set("file", new Blob([data], { type: "application/octet-stream" }), path.split("/").pop() || "file");
        if (writeOptions?.mode !== undefined) form.set("permissions", `0${(writeOptions.mode & 0o7777).toString(8)}`);
        await http.request({ method: "PUT", plane: "data", path: filePath(path), body: form, sandboxId: id });
      },

      async list(id, path) {
        const response = await dataJson<{
          files?: { path?: string; name?: string; size?: number; lastModified?: string; permissions?: string }[];
          subdirectories?: { path?: string; name?: string }[];
        }>({ method: "GET", plane: "data", path: filePath(path), sandboxId: id });
        const entries: FileInfo[] = [];
        const modeOf = (value: string | number | undefined) => {
          if (value === undefined) return undefined;
          if (typeof value === "number") return value & 0o7777;
          if (/^\d+$/.test(value)) {
            const raw = Number.parseInt(value, 8);
            // Listings use Go's FileMode, whose setuid/setgid/sticky bits are outside the Unix bits.
            return (raw & 0o777) | (raw & 8_388_608 ? 0o4000 : 0) | (raw & 4_194_304 ? 0o2000 : 0) | (raw & 1_048_576 ? 0o1000 : 0);
          }
          if (value.length >= 10) {
            let mode = 0;
            const bits = ["r", "w", "x"];
            for (let index = 1; index <= 9; index++) {
              if (value[index] === bits[(index - 1) % 3] || "stST".includes(value[index]!)) mode |= 1 << (9 - index);
            }
            return mode;
          }
          return undefined;
        };
        const modifiedOf = (value: string | undefined) => {
          const parsed = value ? Date.parse(value) : Number.NaN;
          return Number.isFinite(parsed) ? parsed : 0;
        };
        for (const file of response.files ?? []) {
          const name = file.name ?? file.path?.split("/").pop();
          if (!name) continue;
          const permissionText = typeof file.permissions === "string" ? file.permissions : undefined;
          const rawMode = permissionText && /^\d+$/.test(permissionText) ? Number.parseInt(permissionText, 8) : 0;
          entries.push({
            path: file.path?.startsWith("/") ? file.path : joinPath(path, name),
            // Go's FileMode includes its symlink bit in the octal permissions the listing returns.
            type: permissionText?.startsWith("l") || (rawMode & 0o1000000000) !== 0 ? "symlink" : "file",
            size: file.size ?? 0,
            modifiedAt: modifiedOf(file.lastModified),
            mode: modeOf(file.permissions),
          });
        }
        const directories = (response.subdirectories ?? []).flatMap((directory) => {
          const name = directory.name ?? directory.path?.split("/").pop();
          if (!name) return [];
          const directoryPath = directory.path?.startsWith("/") ? directory.path : joinPath(path, name);
          return [{ directoryPath, fallback: { path: directoryPath, type: "directory" as const, size: 0, modifiedAt: 0 } }];
        });
        // Directory metadata is absent from Blaxel's listing. Stat a few at a time rather than turning a wide
        // build directory into hundreds of sequential round trips; fall back to type/path alone if one stat fails.
        const stats: FileInfo[] = [];
        for (let index = 0; index < directories.length; index += 8) {
          stats.push(
            ...(await Promise.all(
              directories.slice(index, index + 8).map(async ({ directoryPath, fallback }) => {
                try {
                  return await provider.files.stat(id, directoryPath);
                } catch {
                  return fallback;
                }
              }),
            )),
          );
        }
        entries.push(...stats);
        return entries;
      },

      async stat(id, path): Promise<FileInfo> {
        const response = await http.request({ method: "HEAD", plane: "data", path: filePath(path), sandboxId: id });
        const type = response.headers.get("x-file-type");
        if (!type) throw fail(`${path} does not exist`, "file_not_found", id);
        const modeText = response.headers.get("x-file-mode");
        const mode = modeText ? Number.parseInt(modeText, 8) : Number.NaN;
        const size = Number(response.headers.get("content-length") ?? "0");
        const modified = Date.parse(response.headers.get("last-modified") ?? "");
        return {
          path,
          type: type === "directory" ? "directory" : type === "symlink" ? "symlink" : "file",
          size: Number.isFinite(size) ? size : 0,
          modifiedAt: Number.isFinite(modified) ? modified : 0,
          ...(Number.isFinite(mode) ? { mode: mode & 0o7777 } : {}),
        };
      },

      async remove(id, path, removeOptions) {
        await http.request({
          method: "DELETE",
          plane: "data",
          path: filePath(path),
          query: { recursive: removeOptions.recursive === true },
          sandboxId: id,
        });
      },

      async mkdir(id, path) {
        await http.request({
          method: "PUT",
          plane: "data",
          path: filePath(path),
          body: { isDirectory: true },
          sandboxId: id,
        });
      },

      async chmod(id, path, mode) {
        // Multipart permissions apply only when a file is created, so changing one in place goes through chmod.
        const quoted = `'${path.replaceAll("'", "'\\''")}'`;
        let stderr = "";
        const result = await provider.exec(id, {
          command: `chmod ${(mode & 0o7777).toString(8)} ${quoted}`,
          cwd: "/",
          env: {},
          timeoutMs: 10_000,
          onChunk(chunk) {
            if (chunk.stream === "stderr" && stderr.length < 4096) stderr += chunk.text;
          },
        });
        if (result.timedOut) throw fail(`chmod ${path} timed out`, "timeout", id);
        if (result.exitCode !== 0) {
          if (/No such file or directory/i.test(stderr)) throw fail(`${path} does not exist`, "file_not_found", id);
          throw fail(`chmod ${path} failed with exit code ${result.exitCode}`, "provider", id);
        }
      },
    },

    async previewUrl(id, port) {
      const name = `vmbridge-${port}`;
      let preview: BlaxelPreview | undefined;
      try {
        preview = await json<BlaxelPreview>({
          method: "GET",
          path: `/sandboxes/${encodeURIComponent(id)}/previews/${encodeURIComponent(name)}`,
          sandboxId: id,
        });
      } catch (error) {
        if (!(error instanceof SandboxError) || error.code !== "not_found") throw error;
      }
      if (!preview) {
        try {
          preview = await json<BlaxelPreview>({
            method: "POST",
            path: `/sandboxes/${encodeURIComponent(id)}/previews`,
            body: { metadata: { name }, spec: { port, public: false } },
            sandboxId: id,
          });
        } catch (error) {
          // Another wake can create the deterministic preview at the same time.
          try {
            preview = await json<BlaxelPreview>({
              method: "GET",
              path: `/sandboxes/${encodeURIComponent(id)}/previews/${encodeURIComponent(name)}`,
              sandboxId: id,
            });
          } catch {
            throw error;
          }
        }
      }
      if (preview.spec?.port !== port || preview.spec?.public !== false) {
        throw fail("the preview name is already used by a different or public preview", "invalid_argument", id);
      }
      const url = preview.spec?.url;
      if (!url) throw fail("the preview response did not include a URL", "provider", id);
      const expiresAt = new Date(Date.now() + 24 * 60 * 60 * 1000);
      let token: BlaxelPreviewToken | undefined;
      try {
        const tokens = await json<BlaxelPreviewToken[]>({
          method: "GET",
          path: `/sandboxes/${encodeURIComponent(id)}/previews/${encodeURIComponent(name)}/tokens`,
          sandboxId: id,
        });
        token = tokens
          .filter((candidate) => candidate.spec?.token && !candidate.spec.expired && Date.parse(candidate.spec.expiresAt ?? "") > Date.now() + 3_600_000)
          .sort((a, b) => Date.parse(b.spec?.expiresAt ?? "") - Date.parse(a.spec?.expiresAt ?? ""))[0];
      } catch {
        // Some API versions only return freshly minted token values; minting still works there.
      }
      if (!token) {
        token = await json<BlaxelPreviewToken>({
          method: "POST",
          path: `/sandboxes/${encodeURIComponent(id)}/previews/${encodeURIComponent(name)}/tokens`,
          body: { metadata: { name: `vmbridge-${Date.now()}` }, spec: { expiresAt: expiresAt.toISOString() } },
          sandboxId: id,
        });
      }
      if (!token.spec?.token) throw fail("the preview token response did not include a token", "provider", id);
      previewSecrets.add(token.spec.token);
      const tokenExpiresAt = Date.parse(token.spec.expiresAt ?? "");
      return {
        url,
        headers: { "X-Blaxel-Preview-Token": token.spec.token },
        ...(Number.isFinite(tokenExpiresAt) ? { expiresAt: tokenExpiresAt } : {}),
      };
    },

    native(id) {
      return { sandboxId: id };
    },

    async pause(id) {
      await standby(id);
    },

    async resume(id) {
      await resume(id);
    },

    async isStopped(id) {
      const sandbox = await readControl(id);
      const status = sandbox.status ?? "";
      return status === "TERMINATED" || status === "FAILED" || status === "DEACTIVATED" || sandbox.state === "STANDBY" || status === "ARCHIVED";
    },

    async verify() {
      await json({ method: "GET", path: "/sandboxes", query: { limit: 1 } });
    },

    async regions() {
      const locations = await json<BlaxelLocation[]>({ method: "GET", path: "/locations" });
      return [
        { value: "", label: "Closest to you" },
        ...locations
          .map((location) => {
            const value = location.region ?? location.name;
            if (!value || (location.status && location.status !== "healthy")) return undefined;
            const country = location.country?.toUpperCase();
            const place = [location.location, country].filter(Boolean).join(", ");
            return { value, label: place || location.displayName || value };
          })
          .filter((location): location is SelectOption => location !== undefined)
          .filter((location, index, all) => all.findIndex((candidate) => candidate.value === location.value) === index),
      ];
    },

    async machine(id) {
      const sandbox = await readControl(id);
      const memoryMb = sandbox.spec?.runtime?.memory;
      const memoryGb = memoryMb ? memoryMb / 1024 : null;
      return {
        name: null,
        ...(sandbox.spec?.region ? { zone: sandbox.spec.region } : {}),
        machine: memoryGb ? `${memoryGb} GB Blaxel sandbox` : null,
        ...(memoryGb ? { memoryGb } : {}),
        runningHourly: memoryGb === null ? null : memoryGb * blaxelRates.gibHour,
        asleepHourly: null,
        spotCapacity: null,
      };
    },

    async reachableHosts(id) {
      const sandbox = await readControl(id);
      const proxy = sandbox.spec?.network?.proxy;
      const firewall = sandbox.spec?.network?.firewall;
      if (!proxy || !firewall?.rulesets?.includes("proxy")) return null;
      const hosts = proxy.allowedDomains;
      if (!Array.isArray(hosts)) return null;
      return hosts.length === 1 && hosts[0] === "restricted.invalid" ? [] : hosts;
    },
  };

  return provider;
}

export const blaxelProvider: ProviderDefinition = {
  id: "blaxel",
  label: "Blaxel",
  website: "https://blaxel.ai",
  experimental: true,
  fields: [
    { key: "apiKey", label: "API key", kind: "secret", required: true, help: "Create one in your Blaxel workspace settings." },
    { key: "workspace", label: "Workspace", kind: "text", required: true, help: "The workspace slug in your Blaxel console URL." },
    regionField([
      { value: "", label: "Closest to you" },
      { value: "us-pdx-1", label: "Oregon, US" },
      { value: "us-was-1", label: "Ashburn, Virginia, US" },
      { value: "eu-lon-1", label: "London, EU" },
      { value: "eu-fra-1", label: "Frankfurt, EU" },
    ]),
  ],
  features: {
    sleep: "pause",
    keepsDisk: true,
    keepsMemory: true,
    limitsInternet: true,
  },
  sizes: [shape(2, 4), shape(4, 8), shape(8, 16), shape(16, 32)],
  defaultSize: "4x8",
  idleMinutes: 15,

  open(config) {
    const apiKey = required(config, "apiKey", "Blaxel API key");
    required(config, "workspace", "Blaxel workspace");
    const provider = blaxel({
      apiKey: () => config.latest?.().apiKey ?? apiKey,
      workspace: () => config.latest?.().workspace ?? config.values.workspace ?? "",
      region: config.values.region || undefined,
    });
    const base = sdkDriver({ id: "blaxel", provider, sleep: "pause", reachableHosts: (id) => provider.reachableHosts(id) });
    return {
      ...base,
      verify: () => provider.verify(),
      async options(field) {
        if (field !== "region") return [];
        return provider.regions();
      },
      machine: (id) => provider.machine(id),
      async wake(vm) {
        if (vm.checkpoint) return base.wake(vm);
        const box = await base.connect(vm.sandboxId);
        // Unlike the generic driver, do not trust a control-plane RUNNING row alone: the data plane can still be cold.
        await provider.resume!(vm.sandboxId);
        return box;
      },
      async keepAlive(box) {
        // Blaxel's scale-to-zero idle timer is on the sandbox data plane, not on control-plane fleet polling.
        // Do not ping a sandbox already in standby: every data-plane request is also a wake request.
        if ((await provider.connect(box.id)).state !== "running") return;
        await provider.api.request({ method: "GET", plane: "data", path: "/health", sandboxId: box.id, timeoutMs: 10_000 });
      },
    };
  },
};
