import { afterEach, describe, expect, test } from "bun:test";
import type { OutputChunk } from "@opencoredev/sandbox-sdk/provider";
import { fakeProvider, restoreProviders } from "./provider-fakes.ts";

afterEach(restoreProviders);

async function openBlaxel() {
  const fake = fakeProvider("blaxel");
  const provider = fake.open().sdk!;
  const sandbox = await provider.create({
    key: "vm-1",
    labels: { vmbridge: "b1" },
    ports: [3773],
    size: { cpu: 4, memoryMb: 8192 },
  });
  return { ...fake, provider, sandbox };
}

describe("Blaxel", () => {
  test("creates a deterministically named sandbox with memory, ports, and an allowlist", async () => {
    const fake = fakeProvider("blaxel");
    const provider = fake.open().sdk!;
    const sandbox = await provider.create({
      key: "vm-1",
      labels: { vmbridge: "b1" },
      ports: [3773, 4096],
      size: { cpu: 4, memoryMb: 8192 },
      network: { allow: ["github.com", "*.github.com"] },
    });
    const request = fake.account.vms.get(sandbox.id)!.request as {
      metadata: { name: string; externalId: string; labels: Record<string, string> };
      spec: { runtime: { generation?: string; memory: number; ports: { target: number; protocol: string }[]; envs: { name: string; value: string; secret: boolean }[] }; network: { firewall: { rulesets: string[] }; proxy: { routing: string[]; allowedDomains: string[] } } };
    };
    expect(request.metadata.name).toBe(sandbox.id);
    expect(request.metadata.name).toMatch(/^vb-vm-1-[0-9a-f]{16}$/);
    expect(request.metadata.externalId).toBe("vm-1");
    expect(request.metadata.labels).toMatchObject({ vmbridge: "b1" });
    expect(request.spec.runtime.generation).toBe("mk3");
    expect(request.spec.runtime.memory).toBe(8192);
    expect(request.spec.runtime.ports).toEqual([
      { target: 3773, protocol: "HTTP" },
      { target: 4096, protocol: "HTTP" },
    ]);
    expect(request.spec.network).toEqual({
      firewall: { rulesets: ["proxy"] },
      proxy: { routing: [], allowedDomains: ["github.com", "*.github.com"] },
    });
    expect(request.spec.runtime.envs).toContainEqual({ name: "NODE_USE_ENV_PROXY", value: "1", secret: false });
    expect(await fake.open().reachableHosts?.(sandbox.id)).toEqual(["github.com", "*.github.com"]);
  });

  test("does not make a double-hyphen name when the readable key prefix ends in one", async () => {
    const provider = fakeProvider("blaxel").open().sdk!;
    const sandbox = await provider.create({ key: `${"a".repeat(25)}-z`, labels: {}, size: { cpu: 2, memoryMb: 4096 } });
    expect(sandbox.id).not.toInclude("--");
    expect(sandbox.id.length).toBeLessThanOrEqual(49);
  });

  test("streams exact process output and returns the exit code", async () => {
    const { provider, sandbox } = await openBlaxel();
    const chunks: OutputChunk[] = [];
    const result = await provider.exec(sandbox.id, {
      command: "echo hello",
      cwd: "/",
      env: {},
      timeoutMs: 5_000,
      onChunk: (chunk) => chunks.push(chunk),
    });
    expect(result).toEqual({ exitCode: 0, timedOut: false });
    expect(chunks).toEqual([{ stream: "stdout", text: "hello\n" }]);

    expect(
      await provider.exec(sandbox.id, { command: "exit 7", cwd: "/", env: {}, timeoutMs: 5_000, onChunk() {} }),
    ).toEqual({ exitCode: 7, timedOut: false });
  });

  test("a command timeout kills the remote process", async () => {
    const { account, provider, sandbox } = await openBlaxel();
    const result = await provider.exec(sandbox.id, { command: "sleep 30", cwd: "/", env: {}, timeoutMs: 30, onChunk() {} });
    expect(result).toEqual({ exitCode: null, timedOut: true });
    expect(account.sent(/^DELETE .*\/process\/[^/]+\/kill$/).length).toBe(1);
  });

  test("reads, writes, lists, stats, chmods, and removes files", async () => {
    const { provider, sandbox } = await openBlaxel();
    const bytes = new TextEncoder().encode("hello world");
    await provider.files.write(sandbox.id, "/workspace/dir/file.txt", bytes, { mode: 0o600 });
    expect([...(await provider.files.read(sandbox.id, "/workspace/dir/file.txt"))]).toEqual([...bytes]);
    expect([...(await provider.files.readRange!(sandbox.id, "/workspace/dir/file.txt", { offset: 1, length: 5 }))]).toEqual([...new TextEncoder().encode("ello ")]);
    expect(await provider.files.stat(sandbox.id, "/workspace/dir/file.txt")).toMatchObject({ type: "file", size: bytes.length, mode: 0o600 });

    await provider.files.mkdir(sandbox.id, "/workspace/another/nested");
    const entries = await provider.files.list(sandbox.id, "/workspace");
    expect(entries).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ path: "/workspace/dir", type: "directory" }),
        expect.objectContaining({ path: "/workspace/another", type: "directory" }),
      ]),
    );
    expect(await provider.files.list(sandbox.id, "/workspace/dir")).toEqual([expect.objectContaining({ path: "/workspace/dir/file.txt", type: "file", size: bytes.length })]);

    await provider.files.chmod!(sandbox.id, "/workspace/dir/file.txt", 0o755);
    expect((await provider.files.stat(sandbox.id, "/workspace/dir/file.txt")).mode).toBe(0o755);
    await provider.files.remove(sandbox.id, "/workspace", { recursive: true });
    await expect(provider.files.stat(sandbox.id, "/workspace/dir/file.txt")).rejects.toMatchObject({ code: "file_not_found" });
  });

  test("creates a private preview with a token header", async () => {
    const { provider, sandbox } = await openBlaxel();
    const preview = await provider.previewUrl(sandbox.id, 3773);
    expect(preview.url).toBe(`https://preview-${sandbox.id}.blaxel.test`);
    expect(preview.headers).toEqual({ "X-Blaxel-Preview-Token": "preview-token" });
  });

  test("standby and resume use the data plane and report control-plane state", async () => {
    const { account, provider, sandbox } = await openBlaxel();
    await provider.pause!(sandbox.id);
    expect(account.sent(/^POST .*\/standby$/).length).toBe(1);
    expect((await provider.connect(sandbox.id)).state).toBe("paused");
    await provider.resume!(sandbox.id);
    expect(account.sent(/^POST .*\/resume$/).length).toBe(1);
    expect((await provider.connect(sandbox.id)).state).toBe("running");
  });
});
