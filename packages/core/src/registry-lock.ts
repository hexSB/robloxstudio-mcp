import * as fs from 'node:fs/promises';
import * as path from 'node:path';
import { randomUUID } from 'node:crypto';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { AsyncLocalStorage } from 'node:async_hooks';
import { setTimeout as delay } from 'node:timers/promises';

// The registry lock is a directory that only ever appears already populated: each
// acquirer writes `<token>.json` into a private candidate directory and renames it to
// `.lock`. Release renames it back. A waiter that reclaims an abandoned lock removes only
// the token file it judged abandoned, so it can never delete a newer holder's lock.

const exec = promisify(execFile);
const context = new AsyncLocalStorage<Set<string>>();
const queues = new Map<string, Promise<void>>();

export type RegistryProcessIdentity =
  | { status: 'running'; startedAt?: string }
  | { status: 'dead' }
  | { status: 'unknown' };

export interface RegistryLockOwner {
  pid: number;
  token: string;
  createdAt: number;
  operation?: string;
  startedAt?: string;
}

export interface RegistryLockOptions {
  timeoutMs?: number;
  inspectProcess?: (pid: number) => Promise<RegistryProcessIdentity>;
}

const LEGACY_OWNER_FILE = 'owner.json';

export async function registryProcessIdentity(pid: number): Promise<RegistryProcessIdentity> {
  try {
    process.kill(pid, 0);
  } catch (error) {
    return { status: (error as NodeJS.ErrnoException).code === 'ESRCH' ? 'dead' : 'unknown' };
  }
  try {
    if (process.platform === 'win32') {
      const { stdout } = await exec('powershell.exe', [
        '-NoProfile',
        '-NonInteractive',
        '-Command',
        `(Get-Process -Id ${pid} -ErrorAction Stop).StartTime.ToUniversalTime().Ticks.ToString()`,
      ], { timeout: 2000, windowsHide: true });
      const ticks = stdout.trim();
      return /^\d+$/.test(ticks) ? { status: 'running', startedAt: ticks } : { status: 'unknown' };
    }
    if (process.platform === 'linux') {
      const [stat, boot] = await Promise.all([
        fs.readFile(`/proc/${pid}/stat`, 'utf8'),
        fs.readFile('/proc/sys/kernel/random/boot_id', 'utf8'),
      ]);
      const ticks = stat.slice(stat.lastIndexOf(')') + 2).split(' ')[19];
      return ticks ? { status: 'running', startedAt: `${boot.trim()}:${ticks}` } : { status: 'unknown' };
    }
    return { status: 'running' };
  } catch {
    return { status: 'unknown' };
  }
}

let selfIdentity: Promise<RegistryProcessIdentity> | undefined;

async function readOwner(lockDir: string): Promise<{ owner: RegistryLockOwner; file: string } | undefined> {
  try {
    const names = await fs.readdir(lockDir);
    const file = names.find((name) => /^[a-f0-9-]{36}\.json$/.test(name)) ?? LEGACY_OWNER_FILE;
    const owner = JSON.parse(await fs.readFile(path.join(lockDir, file), 'utf8')) as RegistryLockOwner;
    if (!Number.isInteger(owner.pid) || owner.pid <= 0 || typeof owner.token !== 'string' || typeof owner.createdAt !== 'number') {
      return undefined;
    }
    return { owner, file };
  } catch {
    return undefined;
  }
}

// Removes one abandoned owner file, then the lock directory only if nothing else is in it.
async function removeGeneration(lockDir: string, file: string): Promise<void> {
  try {
    await fs.unlink(path.join(lockDir, file));
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
  }
  try {
    await fs.rmdir(lockDir);
  } catch (error) {
    if (!['ENOENT', 'ENOTEMPTY', 'EEXIST'].includes((error as NodeJS.ErrnoException).code ?? '')) throw error;
  }
}

// Windows briefly refuses renames while antivirus or indexers hold a handle.
export async function renameWithSharingRetries(source: string, destination: string): Promise<void> {
  const deadline = Date.now() + 2000;
  for (;;) {
    try {
      await fs.rename(source, destination);
      return;
    } catch (error) {
      const code = (error as NodeJS.ErrnoException).code ?? '';
      if (!['EPERM', 'EACCES', 'EBUSY'].includes(code) || Date.now() >= deadline) throw error;
      await delay(10);
    }
  }
}

function isAbandoned(old: RegistryLockOwner, file: string, state: RegistryProcessIdentity): boolean {
  if (state.status === 'dead') return true;
  // A legacy owner.json lock has no start time, so only a dead PID proves it abandoned.
  if (file === LEGACY_OWNER_FILE) return false;
  return state.status === 'running' && !!old.startedAt && !!state.startedAt && old.startedAt !== state.startedAt;
}

export async function withRegistryLock<T>(
  dir: string,
  operation: string,
  fn: () => T | Promise<T>,
  options: RegistryLockOptions = {},
): Promise<T> {
  const lockDir = path.join(path.resolve(dir), '.lock');
  if (context.getStore()?.has(lockDir)) throw new Error(`Nested registry lock acquisition: ${operation}`);
  const timeoutMs = options.timeoutMs ?? 15000;
  const deadline = Date.now() + timeoutMs;
  let lastAcquireError = 'none';

  // Callers in this process queue in order instead of racing each other on the filesystem.
  const previous = queues.get(lockDir) ?? Promise.resolve();
  let releaseQueue!: () => void;
  const ticket = new Promise<void>((resolve) => { releaseQueue = resolve; });
  const tail = previous.then(() => ticket);
  queues.set(lockDir, tail);

  const timeoutError = async () => {
    const owner = (await readOwner(lockDir))?.owner;
    return new Error(
      `Timed out waiting for managed instance registry lock: ${lockDir}; requester=${operation}; ` +
      `ownerPid=${owner?.pid ?? 'unknown'}; ownerOperation=${owner?.operation ?? 'legacy/unknown'}; ` +
      `lockAgeMs=${owner ? Math.max(0, Date.now() - owner.createdAt) : 'unknown'}; ` +
      `ownerStartedAt=${owner?.startedAt ?? 'unknown'}; waitLimitMs=${timeoutMs}; lastAcquireError=${lastAcquireError}`,
    );
  };

  let queueTimer: NodeJS.Timeout | undefined;
  try {
    const queued = await Promise.race([
      previous.then(() => true),
      new Promise<boolean>((resolve) => {
        queueTimer = setTimeout(() => resolve(false), timeoutMs);
        queueTimer.unref();
      }),
    ]);
    clearTimeout(queueTimer);
    if (!queued) throw await timeoutError();

    await fs.mkdir(dir, { recursive: true });
    const inspect = options.inspectProcess ?? registryProcessIdentity;
    const identity = options.inspectProcess ? await inspect(process.pid) : await (selfIdentity ??= inspect(process.pid));
    const owner: RegistryLockOwner = {
      pid: process.pid,
      token: randomUUID(),
      createdAt: Date.now(),
      operation,
      startedAt: identity.status === 'running' ? identity.startedAt : undefined,
    };
    const candidate = path.join(dir, `.lock-candidate-${owner.token}`);
    await fs.mkdir(candidate);
    let acquired = false;
    try {
      for (;;) {
        if (Date.now() >= deadline) throw await timeoutError();
        owner.createdAt = Date.now();
        await fs.writeFile(path.join(candidate, `${owner.token}.json`), JSON.stringify(owner));
        try {
          await fs.rename(candidate, lockDir);
          acquired = true;
          break;
        } catch (error) {
          lastAcquireError = (error as NodeJS.ErrnoException).code ?? 'unknown';
          if (!['EEXIST', 'ENOTEMPTY', 'EPERM', 'EACCES'].includes(lastAcquireError)) throw error;
        }

        const observed = await readOwner(lockDir);
        if (observed && (observed.file === `${observed.owner.token}.json` || observed.file === LEGACY_OWNER_FILE)) {
          const old = observed.owner;
          const state: RegistryProcessIdentity = old.pid === process.pid
            ? { status: 'running', startedAt: owner.startedAt }
            : await inspect(old.pid);
          if (isAbandoned(old, observed.file, state)) {
            try {
              await removeGeneration(lockDir, observed.file);
            } catch (error) {
              if (!['EPERM', 'EACCES', 'EBUSY'].includes((error as NodeJS.ErrnoException).code ?? '')) throw error;
            }
          }
        }
        await delay(Math.min(25, Math.max(1, deadline - Date.now())), undefined, { ref: false });
      }
      return await context.run(new Set([...(context.getStore() ?? []), lockDir]), fn);
    } finally {
      if (acquired) {
        await renameWithSharingRetries(lockDir, candidate);
        await fs.rm(candidate, { recursive: true, force: true, maxRetries: 5, retryDelay: 20 });
      } else {
        await fs.rm(candidate, { recursive: true, force: true });
      }
    }
  } finally {
    clearTimeout(queueTimer);
    releaseQueue();
    void tail.then(() => {
      if (queues.get(lockDir) === tail) queues.delete(lockDir);
    });
  }
}
