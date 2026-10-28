/** Explicit Docker-only native SQL fixture; absent or foreign endpoints fail. */
import { createOperatorEngine } from '../../src/core/engine-factory.ts';
import type { BrainEngine } from '../../src/core/engine.ts';
import { disposePersistenceConsumer } from '../../src/core/persistence/service.ts';

export const backend = process.env.GBRAIN_TEST_B2_BACKEND;
if (Bun.version !== '1.3.14') throw new Error('The reviewed private Bun 1.3.14 toolchain is required.');
if (!['postgres', 'pooler'].includes(backend ?? '') || process.env.GBRAIN_TEST_DB !== '1'
  || process.env.GBRAIN_CI_REQUIRE_PGBOUNCER !== '1') {
  throw new Error('Explicit isolated B2 PostgreSQL/pooler qualification required.');
}
function fixtureUrl(value: string | undefined, hostname: string): string {
  if (!value) throw new Error('Synthetic database endpoint missing.');
  const url = new URL(value);
  if (url.protocol !== 'postgresql:' || url.hostname !== hostname || url.port !== '5432'
    || url.pathname !== '/gbrain_qualification_test' || url.username !== 'postgres'
    || url.password !== 'qualification-only' || url.search || url.hash) {
    throw new Error('Only the reviewed internal Docker database fixture is permitted.');
  }
  return url.toString();
}
const direct = fixtureUrl(process.env.GBRAIN_PGBOUNCER_DIRECT_URL, 'qualification-postgres');
const pooled = fixtureUrl(process.env.GBRAIN_PGBOUNCER_URL, 'qualification-pooler');
const selectedUrl = new URL(backend === 'pooler' ? pooled : direct);
// The native preload scrubs ambient GBRAIN_PREPARE. This is the same validated
// pooler-only URL option as qualification/autopilot/control-backends.
if (backend === 'pooler') selectedUrl.searchParams.set('prepare', 'false');
const connection = (database_url: string) => ({ database_url, poolSize: 4 });
export interface NativeBackend { a: BrainEngine; b: BrainEngine; admin: BrainEngine }

export async function openBackend(): Promise<NativeBackend> {
  const opened: BrainEngine[] = [];
  try {
    const admin = await createOperatorEngine({ engine: 'postgres' });
    opened.push(admin); await admin.connect(connection(direct));
    const [fresh] = await admin.executeRaw<{ pages: unknown; database: string; role: string }>(
      "SELECT to_regclass('public.pages') AS pages,current_database() AS database,current_user AS role");
    if (fresh?.database !== 'gbrain_qualification_test' || fresh.role !== 'postgres' || fresh.pages !== null) {
      throw new Error('A fresh owned synthetic database is required; never adopt or reset an existing brain.');
    }
    await admin.initSchema(); await admin.setConfig('sync.write_through', 'false');
    const a = await createOperatorEngine({ engine: 'postgres' });
    opened.push(a); await a.connect(connection(selectedUrl.toString()));
    const b = await createOperatorEngine({ engine: 'postgres' });
    opened.push(b); await b.connect(connection(selectedUrl.toString()));
    return { a, b, admin };
  } catch (error) { await Promise.allSettled(opened.map(closeEngine)); throw error; }
}
async function closeEngine(engine: BrainEngine): Promise<void> {
  try { await disposePersistenceConsumer(engine); } finally { await engine.disconnect(); }
}
export async function closeBackend(value: NativeBackend | undefined): Promise<void> {
  if (!value) return;
  const results = await Promise.allSettled([value.a, value.b, value.admin].map(closeEngine));
  const failure = results.find(result => result.status === 'rejected');
  if (failure?.status === 'rejected') throw failure.reason;
}

export function deferred<T = void>() {
  let resolve!: (value: T | PromiseLike<T>) => void;
  let reject!: (reason: unknown) => void;
  const promise = new Promise<T>((done, fail) => { resolve = done; reject = fail; });
  return { promise, resolve, reject };
}
export async function until(predicate: () => Promise<boolean>): Promise<void> {
  const deadline = Date.now() + 5000;
  while (Date.now() < deadline) { if (await predicate()) return; await Bun.sleep(25); }
  throw new Error('Required native lock interleaving was not observed.');
}
export async function pid(tx: BrainEngine): Promise<number> {
  const [row] = await tx.executeRaw<{ pid: number }>('SELECT pg_backend_pid() AS pid');
  if (!Number.isInteger(row?.pid)) throw new Error('Native backend identity missing.');
  return row.pid;
}
export async function blocks(admin: BrainEngine, waiter: number, holder: number): Promise<boolean> {
  const [row] = await admin.executeRaw<{ blocked: boolean }>(
    'SELECT $2::int=ANY(pg_blocking_pids($1::int)) AS blocked', [waiter, holder]);
  return row?.blocked === true;
}
export function observedTransactions(engine: BrainEngine,
  observe: (tx: BrainEngine, backendPid: number) => Promise<BrainEngine>): BrainEngine {
  return new Proxy(engine, {
    get(target, key) {
      if (key === 'transaction') return async <T>(fn: (tx: BrainEngine) => Promise<T>) => engine.transaction(async tx => {
        const observed = await observe(tx, await pid(tx));
        return fn(observed);
      });
      const value = Reflect.get(target, key, target); return typeof value === 'function' ? value.bind(target) : value;
    },
  });
}
export function observedStatements(tx: BrainEngine,
  observe: (sql: string, params: unknown[] | undefined) => Promise<void>): BrainEngine {
  return new Proxy(tx, {
    get(target, key) {
      if (key === 'executeRaw') return async (sql: string, params?: unknown[], opts?: { signal?: AbortSignal }) => {
        await observe(sql, params); return tx.executeRaw(sql, params, opts);
      };
      const value = Reflect.get(target, key, target); return typeof value === 'function' ? value.bind(target) : value;
    },
  });
}
