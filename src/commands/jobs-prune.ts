/**
 * `gbrain jobs prune` body (split out of jobs.ts for the module-size ratchet,
 * behaviour-identical). jobs.ts parses the flags and dispatches here.
 */
import { denyManualPurge } from '../core/retention-policy.ts';
import type { MinionQueue } from '../core/minions/queue.ts';

export async function runJobsPrune(queue: MinionQueue, olderThanStr: string, dryRun: boolean): Promise<void> {
  const days = parseInt(olderThanStr, 10);
  if (isNaN(days) || days <= 0) {
    console.error('Error: --older-than must be a positive number (days). Example: --older-than 30d');
    process.exit(1);
  }

  try { await queue.ensureSchema(); }
  catch (e) { console.error(e instanceof Error ? e.message : String(e)); process.exit(1); }

  // #2712: --dry-run previews the count without deleting. It used to be
  // silently ignored (the destructive default ran anyway).
  if (!dryRun) denyManualPurge();
  const report = await queue.pruneWithReport({ olderThan: new Date(Date.now() - days * 86400000), dryRun });
  const count = dryRun ? report.eligible : report.deleted;
  if (dryRun) {
    console.log(`[dry-run] Would prune ${count} jobs in this bounded batch with effective cutoff ${report.scope.cutoff}. Nothing deleted.`);
  } else {
    console.log(`Pruned ${count} jobs in this bounded batch with effective cutoff ${report.scope.cutoff}.`);
  }
  console.log(`Retention batch: ${report.status}; ID range (${report.scope.afterId}, ${report.scope.throughId}]; visited ${report.visited}, candidates ${report.scanned}, eligible ${report.eligible}, deleted ${report.deleted}, excluded ${JSON.stringify(report.excluded)}; more ID scope ${report.remaining ? 'yes' : 'no'}, cursor ${report.nextCursorId}.`);
}
