import { runGenericRetentionSweep } from './minions/retention-sweep.ts';
import type { BrainEngine } from './engine.ts';
import { RETENTION_CLASSES, currentRetentionDecision, withAutomaticRetention, type RetentionDecision } from './retention-policy.ts';
import { purgeExpiredSources } from './destructive-guard.ts';
import { purgeStaleCheckpoints } from './op-checkpoint.ts';
import { purgeVolunteerEventsOlderThanHours } from './context/volunteer-events.ts';

type RetentionWorkClass = 'pages' | 'sources' | 'checkpoints' | 'receipt-history' | 'volunteer-telemetry';
export interface RetentionFailureProgress {
  readonly failed_class: RetentionWorkClass;
  readonly completed_class_counts: Readonly<Partial<Record<RetentionWorkClass, Readonly<{ purged_count: number; blocked_count?: number }>>>>;
}

/** Scheduled cycle and queued global maintenance share this exact policy boundary. */
export async function runRetentionPurge(engine: BrainEngine, dryRun = false,
  onFailureProgress?: (progress: RetentionFailureProgress) => void | Promise<void>): Promise<Record<string, unknown>> {
  const held: string[] = [];
  const decisions: Record<string, RetentionDecision> = {};
  for (const dataClass of RETENTION_CLASSES) {
    decisions[dataClass] = currentRetentionDecision(dataClass);
    if (decisions[dataClass].status === 'retention-held') held.push(dataClass);
  }
  // Retained clone/recovery artifacts have no qualified expiry handler yet.
  if (!held.includes('recovery-artifacts')) held.push('recovery-artifacts');
  if (dryRun) return { status: held.length ? 'retention-held' : 'dry-run', dry_run: true, held_classes: held,
    purged_pages_count: 0, purged_sources_count: 0, purged_checkpoints_count: 0, purged_volunteer_events_count: 0 };
  const heldResult = (value: unknown): value is RetentionDecision => !!value && typeof value === 'object' && 'status' in value && 'reason' in value;
  const completed: Partial<Record<RetentionWorkClass, Readonly<{ purged_count: number; blocked_count?: number }>>> = {};
  let activeClass: RetentionWorkClass = 'pages';
  try {
    const pages = await withAutomaticRetention('pages', hours => engine.purgeDeletedPages(hours));
    if (!heldResult(pages)) completed.pages = Object.freeze({ purged_count: pages.count });
    activeClass = 'sources';
    const sources = await withAutomaticRetention('sources', hours => purgeExpiredSources(engine, hours));
    if (!heldResult(sources)) completed.sources = Object.freeze({ purged_count: sources.purged.length, blocked_count: sources.blocked.length });
    activeClass = 'checkpoints';
    const checkpoints = await withAutomaticRetention('checkpoints', hours => purgeStaleCheckpoints(engine, hours / 24));
    if (!heldResult(checkpoints)) completed.checkpoints = Object.freeze({ purged_count: checkpoints });
    activeClass = 'receipt-history';
    const jobs = await withAutomaticRetention('receipt-history', () => runGenericRetentionSweep(engine));
    if (!heldResult(jobs)) completed['receipt-history'] = Object.freeze({ purged_count: jobs.deleted });
    // Last, so a telemetry failure cannot suppress the canonical classes above.
    activeClass = 'volunteer-telemetry';
    const volunteerEvents = await withAutomaticRetention('volunteer-telemetry', hours => purgeVolunteerEventsOlderThanHours(engine, hours));
    if (!heldResult(volunteerEvents)) completed['volunteer-telemetry'] = Object.freeze({ purged_count: volunteerEvents });
    for (const [dataClass, result] of [['pages', pages], ['sources', sources], ['checkpoints', checkpoints], ['receipt-history', jobs], ['volunteer-telemetry', volunteerEvents]] as const) {
      if (heldResult(result) && !held.includes(dataClass)) held.push(dataClass);
    }
    const jobsIncomplete = !heldResult(jobs) && jobs.status === 'incomplete';
    return { status: held.length ? 'retention-held' : jobsIncomplete ? 'incomplete' : 'completed', held_classes: held,
      purged_pages_count: heldResult(pages) ? 0 : pages.count,
      purged_sources_count: heldResult(sources) ? 0 : sources.purged.length,
      purged_sources_blocked: heldResult(sources) ? [] : sources.blocked,
      purged_checkpoints_count: heldResult(checkpoints) ? 0 : checkpoints,
      purged_jobs_count: heldResult(jobs) ? 0 : jobs.deleted,
      purged_volunteer_events_count: heldResult(volunteerEvents) ? 0 : volunteerEvents,
      jobs_prune_incomplete: jobsIncomplete, jobs_prune_report: jobs,
      // Unqualified recovery/audit filesystem GC remains held independently of page/source windows.
      purged_orphan_clones_count: 0, purged_brainstorm_checkpoints_count: 0, purged_batch_retry_audit_files_count: 0 };
  } catch (error) {
    const progress: RetentionFailureProgress = Object.freeze({ failed_class: activeClass,
      completed_class_counts: Object.freeze({ ...completed }) });
    // Never replace or reclassify the original failure. The per-call observer
    // also carries diagnostics for frozen Errors and primitive thrown values.
    try {
      if (error !== null && (typeof error === 'object' || typeof error === 'function')) {
        Object.defineProperty(error, 'retention_progress', { value: progress, enumerable: true, configurable: true });
      }
    } catch { /* A frozen failure must retain its original identity. */ }
    try { await onFailureProgress?.(progress); } catch { /* Diagnostics cannot replace the original failure. */ }
    throw error;
  }
}
