/**
 * E1 backend selector for the volunteer-telemetry retention tests.
 * Default: in-memory PGLite. GBRAIN_TEST_E1_BACKEND=postgres: a fresh database
 * created next to the isolated Docker qualification server only (never an
 * ambient or production URL). An unknown or incomplete selection fails; it is
 * never a skip.
 */
import type { BrainEngine } from '../../src/core/engine.ts';
import { PGLiteEngine } from '../../src/core/pglite-engine.ts';
import { insertVolunteerEvents } from '../../src/core/context/volunteer-events.ts';
import { isolatedPersistencePostgres } from './persistence-postgres.ts';

export const e1Backend = process.env.GBRAIN_TEST_E1_BACKEND ?? 'pglite';

export async function openVolunteerRetentionBackend(): Promise<{ engine: BrainEngine; close: () => Promise<void> }> {
  if (e1Backend === 'pglite') {
    const engine = new PGLiteEngine();
    await engine.connect({}); await engine.initSchema();
    return { engine, close: () => engine.disconnect() };
  }
  if (e1Backend !== 'postgres') throw new Error(`Unknown GBRAIN_TEST_E1_BACKEND=${e1Backend}`);
  const url = new URL(process.env.DATABASE_URL ?? 'invalid:');
  if (!['postgres:', 'postgresql:'].includes(url.protocol) || url.hostname !== 'qualification-postgres'
    || process.env.GBRAIN_TEST_ALLOW_DATABASE_URL !== '1') {
    throw new Error('E1 PostgreSQL lane requires the isolated Docker qualification server.');
  }
  const { engine, close } = await isolatedPersistencePostgres(url.toString());
  const [v] = await engine.executeRaw<{ version: string; db: string }>(
    "SELECT current_setting('server_version') AS version, current_database() AS db");
  console.log(`E1_BACKEND postgres server_version=${v?.version} database=${v?.db}`);
  return { engine, close };
}

/** Seed one row per age (hours) through the production insert, then backdate it. */
export async function seedVolunteerEvents(engine: BrainEngine, ages: Record<string, number>): Promise<void> {
  await insertVolunteerEvents(engine, Object.keys(ages).map(slug => ({ source_id: 'default', slug, confidence: 0.9,
    match_arm: 'entity', rationale: 'synthetic e1 fixture', channel: 'op' as const })));
  for (const [slug, hours] of Object.entries(ages)) {
    await engine.executeRaw(`UPDATE context_volunteer_events SET volunteered_at = now() - ($1 || ' hours')::interval WHERE slug = $2`,
      [String(hours), slug]);
  }
}

export async function volunteerSlugs(engine: BrainEngine): Promise<string[]> {
  const rows = await engine.executeRaw<{ slug: string }>('SELECT slug FROM context_volunteer_events ORDER BY slug');
  return rows.map(r => r.slug);
}
