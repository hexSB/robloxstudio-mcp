import { spawn } from 'node:child_process';
import { once } from 'node:events';
import * as fs from 'node:fs/promises';
import * as os from 'node:os';
import * as path from 'node:path';
import { pathToFileURL } from 'node:url';
import { withRegistryLock, type RegistryProcessIdentity } from '../registry-lock.js';
import { ManagedInstanceRegistry } from '../managed-instance-registry.js';

const DEAD_PID = 999_999;

describe('registry lock', () => {
  let dir: string;
  const lockDir = () => path.join(dir, '.lock');

  beforeEach(async () => {
    dir = await fs.mkdtemp(path.join(os.tmpdir(), 'robloxstudio-mcp-registry-lock-'));
  });

  afterEach(async () => {
    await fs.rm(dir, { recursive: true, force: true });
  });

  const inspectAs = (states: Record<number, RegistryProcessIdentity>) =>
    async (pid: number): Promise<RegistryProcessIdentity> => states[pid] ?? { status: 'running', startedAt: 'self' };

  async function plantLock(file: string, owner: Record<string, unknown>) {
    await fs.mkdir(lockDir());
    await fs.writeFile(path.join(lockDir(), file), JSON.stringify(owner));
  }

  test('the lock directory appears with its owner file and is gone after release', async () => {
    const seen = await withRegistryLock(dir, 'test', async () => fs.readdir(lockDir()));
    expect(seen).toHaveLength(1);
    expect(seen[0]).toMatch(/^[a-f0-9-]{36}\.json$/);
    expect(await fs.readdir(dir)).toEqual([]);
  });

  test('reclaims a lock whose owner process is dead', async () => {
    const token = '11111111-1111-4111-8111-111111111111';
    await plantLock(`${token}.json`, { pid: DEAD_PID, token, createdAt: Date.now() });
    const inspect = inspectAs({ [DEAD_PID]: { status: 'dead' } });
    await expect(withRegistryLock(dir, 'test', () => 'ok', { inspectProcess: inspect, timeoutMs: 2000 })).resolves.toBe('ok');
  });

  test('reclaims a lock whose owner PID now belongs to a different process', async () => {
    const token = '22222222-2222-4222-8222-222222222222';
    await plantLock(`${token}.json`, { pid: 4242, token, createdAt: Date.now(), startedAt: 'old' });
    const inspect = inspectAs({ 4242: { status: 'running', startedAt: 'new' } });
    await expect(withRegistryLock(dir, 'test', () => 'ok', { inspectProcess: inspect, timeoutMs: 2000 })).resolves.toBe('ok');
  });

  test('reclaims a legacy owner.json lock only when its owner is dead', async () => {
    await plantLock('owner.json', { pid: 4242, token: 'legacy', createdAt: Date.now() });
    const alive = inspectAs({ 4242: { status: 'running', startedAt: 'any' } });
    await expect(withRegistryLock(dir, 'test', () => 'ok', { inspectProcess: alive, timeoutMs: 200 }))
      .rejects.toThrow(/ownerPid=4242.*ownerOperation=legacy\/unknown/);
    const dead = inspectAs({ 4242: { status: 'dead' } });
    await expect(withRegistryLock(dir, 'test', () => 'ok', { inspectProcess: dead, timeoutMs: 2000 })).resolves.toBe('ok');
  });

  test('waits for a live owner and reports it on timeout', async () => {
    const token = '33333333-3333-4333-8333-333333333333';
    await plantLock(`${token}.json`, { pid: 4242, token, createdAt: Date.now(), operation: 'sweep.commit', startedAt: 's' });
    const inspect = inspectAs({ 4242: { status: 'running', startedAt: 's' } });
    await expect(withRegistryLock(dir, 'upsert', () => 'ok', { inspectProcess: inspect, timeoutMs: 200 }))
      .rejects.toThrow(/requester=upsert; ownerPid=4242; ownerOperation=sweep\.commit/);
    expect(await fs.readdir(lockDir())).toEqual([`${token}.json`]);
  });

  test('rejects nested acquisition instead of deadlocking', async () => {
    await expect(withRegistryLock(dir, 'outer', () => withRegistryLock(dir, 'inner', () => 'never')))
      .rejects.toThrow('Nested registry lock acquisition: inner');
  });

  test('serializes writers from two processes without losing events', async () => {
    const registryModuleUrl = pathToFileURL(path.resolve(process.cwd(), 'src/managed-instance-registry.ts')).href;
    const count = 40;
    const child = spawn(process.execPath, [
      '--import', 'tsx', '--input-type=module', '--eval',
      [
        'const { ManagedInstanceRegistry } = await import(process.env.TEST_REGISTRY_MODULE_URL);',
        'const registry = new ManagedInstanceRegistry(process.env.TEST_REGISTRY_DIR);',
        `await Promise.all(Array.from({ length: ${count} }, (_, i) => registry.logEvent({ event: 'child-' + i })));`,
      ].join('\n'),
    ], {
      env: { ...process.env, TEST_REGISTRY_DIR: dir, TEST_REGISTRY_MODULE_URL: registryModuleUrl },
      stdio: 'ignore',
    });
    const exited = once(child, 'exit');
    const registry = new ManagedInstanceRegistry(dir);
    await Promise.all(Array.from({ length: count }, (_, i) => registry.logEvent({ event: `parent-${i}` })));
    expect((await exited)[0]).toBe(0);

    const logs = (await fs.readdir(dir)).filter((name) => name.startsWith('events-'));
    const lines = (await Promise.all(logs.map((name) => fs.readFile(path.join(dir, name), 'utf8')))).join('').trim().split('\n');
    expect(lines).toHaveLength(count * 2);
    expect((await fs.readdir(dir)).filter((name) => name.startsWith('.lock'))).toEqual([]);
  }, 30_000);
});
