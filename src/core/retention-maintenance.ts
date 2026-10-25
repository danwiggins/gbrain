import type { BrainEngine } from './engine.ts';
import { RETENTION_CLASSES, currentRetentionDecision, withAutomaticRetention, type RetentionDecision } from './retention-policy.ts';
import { purgeExpiredSources } from './destructive-guard.ts';
import { purgeStaleCheckpoints } from './op-checkpoint.ts';

/** Scheduled cycle and queued global maintenance share this exact policy boundary. */
export async function runRetentionPurge(engine: BrainEngine, dryRun = false): Promise<Record<string, unknown>> {
  const held: string[] = [];
  const decisions: Record<string, RetentionDecision> = {};
  for (const dataClass of RETENTION_CLASSES) {
    decisions[dataClass] = currentRetentionDecision(dataClass);
    if (decisions[dataClass].status === 'retention-held') held.push(dataClass);
  }
  if (dryRun) return { status: held.length ? 'retention-held' : 'dry-run', dry_run: true, held_classes: held,
    purged_pages_count: 0, purged_sources_count: 0, purged_checkpoints_count: 0 };
  const pages = await withAutomaticRetention('pages', hours => engine.purgeDeletedPages(hours));
  const sources = await withAutomaticRetention('sources', hours => purgeExpiredSources(engine, hours));
  const checkpoints = await withAutomaticRetention('checkpoints', hours => purgeStaleCheckpoints(engine, hours / 24));
  const heldResult = (value: unknown): value is RetentionDecision => !!value && typeof value === 'object' && 'status' in value;
  return { status: held.length ? 'retention-held' : 'completed', held_classes: held,
    purged_pages_count: heldResult(pages) ? 0 : pages.count,
    purged_sources_count: heldResult(sources) ? 0 : sources.purged.length,
    purged_sources_blocked: heldResult(sources) ? [] : sources.blocked,
    purged_checkpoints_count: heldResult(checkpoints) ? 0 : checkpoints,
    // Unqualified recovery/audit filesystem GC remains held independently of page/source windows.
    purged_orphan_clones_count: 0, purged_brainstorm_checkpoints_count: 0, purged_batch_retry_audit_files_count: 0 };
}
