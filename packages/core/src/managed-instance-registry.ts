import * as fs from 'fs/promises';
import * as os from 'os';
import * as path from 'path';
import { renameWithSharingRetries, withRegistryLock } from './registry-lock.js';

const REGISTRY_VERSION = 1;
const EVENT_RETENTION_DAYS = 2;
const TERMINAL_RECORD_RETENTION_MS = 24 * 60 * 60 * 1000;
const DEFAULT_CONFIRMED_EXIT_MISSES = 2;
const DEFAULT_CONFIRMED_EXIT_GRACE_MS = 5000;

export type ManagedInstanceLifecycleState = 'launching' | 'connected' | 'exited' | 'failed';

export interface ManagedInstanceRegistryRecord {
  version: 1;
  recordId: string;
  instanceId?: string;
  source: string;
  nativeProcessId?: number;
  nativeProcessStartedAt?: string;
  spawnPid?: number;
  exe: string;
  args: string[];
  placeId?: number;
  universeId?: number;
  placeVersion?: number;
  localPlaceFile?: string;
  studioWorkingDirectory?: string;
  deleteLocalPlaceFileOnClose?: boolean;
  launchedAt: number;
  attachedAt?: number;
  connectionDeadlineAt?: number;
  state?: ManagedInstanceLifecycleState;
  failedAt?: number;
  exitedAt?: number;
  exitCode?: number;
  failureReason?: string;
  closedAt?: number;
  ownerPid?: number;
  bootId: string;
  processObservationStatus?: 'running' | 'not_running' | 'unknown';
  processAuthorizationState?: 'pending' | 'authorized' | 'released';
  lastProcessObservationAt?: number;
  lastSuccessfulProcessObservationAt?: number;
  lastProcessObservationError?: string;
  consecutiveConfirmedMisses?: number;
  firstConfirmedMissAt?: number;
}

export type ManagedProcessObservation =
  | { status: 'running'; observedAt: number }
  | { status: 'not_running'; observedAt: number; reason: 'missing' | 'identity_mismatch' }
  | { status: 'unknown'; observedAt: number; error: string };

export interface RegistrySweepOptions {
  currentBootId: string;
  now?: number;
  observeProcess?: (record: ManagedInstanceRegistryRecord) => ManagedProcessObservation | Promise<ManagedProcessObservation>;
  cleanupRecord?: (record: ManagedInstanceRegistryRecord) => void | Promise<void>;
  confirmedExitMisses?: number;
  confirmedExitGraceMs?: number;
}

export interface RegistryEvent {
  event: string;
  recordId?: string;
  instanceId?: string;
  source?: string;
  reason?: string;
  action?: string;
}

export function defaultManagedInstanceRegistryDir(): string {
  if (process.env.ROBLOXSTUDIO_MCP_MANAGED_INSTANCE_REGISTRY_DIR) {
    return process.env.ROBLOXSTUDIO_MCP_MANAGED_INSTANCE_REGISTRY_DIR;
  }

  if (process.platform === 'win32' && process.env.LOCALAPPDATA) {
    return path.join(process.env.LOCALAPPDATA, 'robloxstudio-mcp', 'managed-instances', 'v1');
  }

  if (process.platform === 'darwin') {
    return path.join(os.homedir(), 'Library', 'Application Support', 'robloxstudio-mcp', 'managed-instances', 'v1');
  }

  return path.join(os.homedir(), '.local', 'state', 'robloxstudio-mcp', 'managed-instances', 'v1');
}

function ymd(timestamp: number): string {
  return new Date(timestamp).toISOString().slice(0, 10);
}

function eventLogDate(name: string): string | undefined {
  const match = name.match(/^events-(\d{4}-\d{2}-\d{2})\.jsonl$/);
  return match?.[1];
}

function isRecord(value: unknown): value is ManagedInstanceRegistryRecord {
  if (!value || typeof value !== 'object') return false;
  const record = value as Partial<ManagedInstanceRegistryRecord>;
  return record.version === REGISTRY_VERSION &&
    typeof record.recordId === 'string' &&
    typeof record.source === 'string' &&
    typeof record.exe === 'string' &&
    Array.isArray(record.args) &&
    typeof record.launchedAt === 'number' &&
    typeof record.bootId === 'string';
}

export class ManagedInstanceRegistry {
  readonly dir: string;

  constructor(dir = defaultManagedInstanceRegistryDir()) {
    this.dir = dir;
  }

  async upsert(record: ManagedInstanceRegistryRecord): Promise<void> {
    await this.withLock('upsert', () => this.writeRecordUnlocked(record));
  }

  async attachInstanceId(recordId: string, instanceId: string): Promise<void> {
    await this.withLock('attachInstanceId', async () => {
      const record = await this.readRecordUnlocked(recordId);
      if (!record) return;
      record.instanceId = instanceId;
      record.attachedAt = Date.now();
      await this.writeRecordUnlocked(record);
    });
  }

  // Records are replaced by atomic rename, so reads need no lock; only writes take it.
  async findOpenByInstanceId(instanceId: string, options: RegistrySweepOptions): Promise<ManagedInstanceRegistryRecord | undefined> {
    await this.sweep(options);
    return (await this.readOpenRecordsUnlocked()).find((record) => record.instanceId === instanceId);
  }

  async findAnyByInstanceId(instanceId: string): Promise<ManagedInstanceRegistryRecord | undefined> {
    return (await this.readRecordsUnlocked()).find((record) => record.instanceId === instanceId);
  }

  async findAnyByRecordId(recordId: string, options?: RegistrySweepOptions): Promise<ManagedInstanceRegistryRecord | undefined> {
    if (options) await this.sweep(options);
    return this.readRecordUnlocked(recordId);
  }

  async listOpen(options: RegistrySweepOptions): Promise<ManagedInstanceRegistryRecord[]> {
    await this.sweep(options);
    return this.readOpenRecordsUnlocked();
  }

  async listOpenUnchecked(): Promise<ManagedInstanceRegistryRecord[]> {
    return this.readOpenRecordsUnlocked();
  }

  async markClosed(recordId: string, closedAt = Date.now()): Promise<void> {
    await this.withLock('markClosed', async () => {
      const record = await this.readRecordUnlocked(recordId);
      if (!record) return;
      record.closedAt = closedAt;
      await this.writeRecordUnlocked(record);
    });
  }

  async delete(recordId: string): Promise<void> {
    await this.withLock('delete', () => this.deleteRecordUnlocked(recordId));
  }

  async logEvent(event: RegistryEvent, now = Date.now()): Promise<void> {
    await this.withLock('logEvent', () => this.appendEventUnlocked(event, now));
  }

  // Process observation and baseplate cleanup can be slow (they may spawn PowerShell), so
  // they run outside the lock. Each record change is committed under the lock only if the
  // record file still has the contents the decision was based on.
  async sweep(options: RegistrySweepOptions): Promise<void> {
    const now = options.now ?? Date.now();
    await this.withLock('sweep.events', () => this.cleanupOldEventLogsUnlocked(now));

    for (const file of await this.recordFilesUnlocked()) {
      let raw: string;
      try {
        raw = await fs.readFile(file, 'utf8');
      } catch {
        continue;
      }
      const decision = await this.decideSweep(raw, options, now);
      if (!decision) continue;

      const applied = await this.withLock('sweep.commit', async () => {
        let current: string;
        try {
          current = await fs.readFile(file, 'utf8');
        } catch {
          return false;
        }
        if (current !== raw) return false;
        if (decision.remove) await fs.rm(file, { force: true });
        else if (decision.replacement) await this.writeRecordUnlocked(decision.replacement);
        if (decision.event) await this.appendEventUnlocked(decision.event, now);
        return true;
      });
      if (applied && decision.cleanup && decision.replacement) await this.cleanupRecord(options, decision.replacement);
    }
  }

  private async decideSweep(raw: string, options: RegistrySweepOptions, now: number): Promise<{
    remove?: boolean;
    replacement?: ManagedInstanceRegistryRecord;
    event?: RegistryEvent;
    cleanup?: boolean;
  } | undefined> {
    let parsed: unknown;
    try {
      parsed = JSON.parse(raw);
    } catch {
      return {
        remove: true,
        event: { event: 'registry_pruned_malformed_record', reason: 'parse_error', action: 'deleted_record' },
      };
    }
    const version = parsed && typeof parsed === 'object' ? (parsed as { version?: unknown }).version : undefined;
    if (typeof version === 'number' && version > REGISTRY_VERSION) return undefined;
    if (!isRecord(parsed)) {
      return {
        remove: true,
        event: { event: 'registry_pruned_malformed_record', reason: 'invalid_shape', action: 'deleted_record' },
      };
    }

    const terminalAt = parsed.closedAt ?? parsed.exitedAt;
    if (terminalAt !== undefined) {
      if (now - terminalAt <= TERMINAL_RECORD_RETENTION_MS) return undefined;
      return {
        remove: true,
        event: {
          event: 'registry_pruned_terminal_record',
          recordId: parsed.recordId,
          instanceId: parsed.instanceId,
          source: parsed.source,
          reason: 'terminal_retention_expired',
          action: 'deleted_record',
        },
      };
    }

    const record: ManagedInstanceRegistryRecord = { ...parsed };
    const exited = (exitedAt: number, reason: string, previousBoot: boolean) => {
      record.state = record.state === 'failed' ? 'failed' : 'exited';
      record.exitedAt = exitedAt;
      record.closedAt = exitedAt;
      return {
        replacement: record,
        cleanup: true,
        event: {
          event: previousBoot ? 'registry_marked_previous_boot_exited' : 'registry_marked_process_exited',
          recordId: record.recordId,
          instanceId: record.instanceId,
          source: record.source,
          reason,
          action: 'marked_exited_and_cleaned_baseplate',
        },
      };
    };

    if (parsed.bootId !== options.currentBootId &&
        options.currentBootId && !options.currentBootId.endsWith(':unknown-boot') &&
        parsed.bootId && !parsed.bootId.endsWith(':unknown-boot')) {
      record.failureReason ??= 'Studio process belongs to a previous host boot.';
      return exited(now, 'boot_id_changed', true);
    }

    if (!options.observeProcess || !(parsed.nativeProcessId || parsed.spawnPid)) return undefined;

    const observation = await options.observeProcess({ ...parsed });
    const previousObservationAt = parsed.lastProcessObservationAt;
    // Older evidence (e.g. a snapshot started before this launch) never overrides newer.
    if (previousObservationAt !== undefined && observation.observedAt < previousObservationAt) return undefined;
    record.lastProcessObservationAt = observation.observedAt;
    if (observation.status === 'unknown') {
      record.processObservationStatus = 'unknown';
      record.lastProcessObservationError = observation.error;
      record.consecutiveConfirmedMisses = 0;
      record.firstConfirmedMissAt = undefined;
      return { replacement: record };
    }

    record.lastSuccessfulProcessObservationAt = observation.observedAt;
    record.lastProcessObservationError = undefined;
    if (observation.status === 'running') {
      record.processObservationStatus = 'running';
      record.consecutiveConfirmedMisses = 0;
      record.firstConfirmedMissAt = undefined;
      return { replacement: record };
    }

    // A first miss can share the running observation's timestamp, just as in the in-memory manager.
    const isNewMiss = parsed.processObservationStatus !== 'not_running' || previousObservationAt !== observation.observedAt;
    record.processObservationStatus = 'not_running';
    if (isNewMiss) {
      record.consecutiveConfirmedMisses = (record.consecutiveConfirmedMisses ?? 0) + 1;
      record.firstConfirmedMissAt ??= observation.observedAt;
    }
    const requiredMisses = options.confirmedExitMisses ?? DEFAULT_CONFIRMED_EXIT_MISSES;
    const graceMs = options.confirmedExitGraceMs ?? DEFAULT_CONFIRMED_EXIT_GRACE_MS;
    const confirmedAbsent = observation.reason === 'identity_mismatch' || (
      isNewMiss &&
      (record.consecutiveConfirmedMisses ?? 0) >= requiredMisses &&
      observation.observedAt - (record.firstConfirmedMissAt ?? observation.observedAt) >= graceMs
    );
    if (!confirmedAbsent) return { replacement: record };

    record.failureReason = observation.reason === 'identity_mismatch'
      ? 'Studio process identity changed; the retained PID was not reused.'
      : record.instanceId
        ? 'Studio process exited.'
        : 'Studio process exited before the MCP plugin connected.';
    return exited(observation.observedAt, observation.reason === 'identity_mismatch' ? 'identity_mismatch' : 'pid_not_running', false);
  }

  private withLock<T>(operation: string, fn: () => T | Promise<T>): Promise<T> {
    return withRegistryLock(this.dir, operation, fn);
  }

  private async ensureDir() {
    await fs.mkdir(this.dir, { recursive: true });
  }

  private recordPath(recordId: string): string {
    return path.join(this.dir, `${recordId}.json`);
  }

  private async recordFilesUnlocked(): Promise<string[]> {
    await this.ensureDir();
    return (await fs.readdir(this.dir))
      .filter((name) => name.endsWith('.json'))
      .map((name) => path.join(this.dir, name));
  }

  private async readRecordUnlocked(recordId: string): Promise<ManagedInstanceRegistryRecord | undefined> {
    try {
      const parsed = JSON.parse(await fs.readFile(this.recordPath(recordId), 'utf8'));
      return isRecord(parsed) ? parsed : undefined;
    } catch {
      return undefined;
    }
  }

  private async readOpenRecordsUnlocked(): Promise<ManagedInstanceRegistryRecord[]> {
    return (await this.readRecordsUnlocked()).filter((record) => record.closedAt === undefined);
  }

  private async readRecordsUnlocked(): Promise<ManagedInstanceRegistryRecord[]> {
    const records: ManagedInstanceRegistryRecord[] = [];
    for (const file of await this.recordFilesUnlocked()) {
      try {
        const parsed = JSON.parse(await fs.readFile(file, 'utf8'));
        if (!isRecord(parsed)) continue;
        records.push(parsed);
      } catch {
        // Malformed records are removed by sweep; reads stay tolerant.
      }
    }
    return records;
  }

  private async writeRecordUnlocked(record: ManagedInstanceRegistryRecord): Promise<void> {
    await this.ensureDir();
    const finalPath = this.recordPath(record.recordId);
    const tmpPath = path.join(this.dir, `${record.recordId}.${process.pid}.${Date.now()}.tmp`);
    const fd = await fs.open(tmpPath, 'w');
    try {
      await fd.writeFile(`${JSON.stringify(record, null, 2)}\n`, 'utf8');
      await fd.sync();
    } finally {
      await fd.close();
    }
    try {
      await renameWithSharingRetries(tmpPath, finalPath);
    } finally {
      await fs.rm(tmpPath, { force: true });
    }
  }

  private async deleteRecordUnlocked(recordId: string): Promise<void> {
    await fs.rm(this.recordPath(recordId), { force: true });
  }

  private async appendEventUnlocked(event: RegistryEvent, now: number): Promise<void> {
    const file = path.join(this.dir, `events-${ymd(now)}.jsonl`);
    await fs.appendFile(file, `${JSON.stringify({
      ts: new Date(now).toISOString(),
      ...event,
    })}\n`, 'utf8');
  }

  private async cleanupOldEventLogsUnlocked(now: number): Promise<void> {
    await this.ensureDir();
    const cutoff = ymd(now - EVENT_RETENTION_DAYS * 24 * 60 * 60 * 1000);
    for (const name of await fs.readdir(this.dir)) {
      const date = eventLogDate(name);
      if (!date || date >= cutoff) continue;
      try {
        await fs.rm(path.join(this.dir, name), { force: true });
      } catch {
        // Event cleanup is best-effort diagnostics hygiene.
      }
    }
  }

  private async cleanupRecord(options: RegistrySweepOptions, record: ManagedInstanceRegistryRecord) {
    try {
      await options.cleanupRecord?.(record);
    } catch {
      await this.logEvent({
        event: 'registry_cleanup_failed',
        recordId: record.recordId,
        instanceId: record.instanceId,
        source: record.source,
        reason: 'cleanup_record_error',
      }, options.now ?? Date.now());
    }
  }
}
