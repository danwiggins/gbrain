/**
 * retrieval_readiness: the post-migration retrieval rebuild, reported fail-loud.
 *
 * fail  activation-held projection jobs remain (pages unsearchable until the
 *       budgeted `gbrain retrieval-rebuild` installs them); or, once a rebuild
 *       window has run on this brain, any sealed markdown chunk lacks a
 *       verified vector for the configured profile; or the proof is unreadable
 * warn  a rebuild ran but no embedding profile is configured to verify it
 * ok    otherwise (ordinary async embedding backlog belongs to the embedding
 *       checks; it is shown in the message, never hidden)
 *
 * Details always carry the counts and, when a rebuild has run, whether it
 * adopted pre-migration vectors (provenance-qualified reuse) and how many.
 */
import type { BrainEngine } from '../../../core/engine.ts';
import type { Check } from '../../doctor.ts';
import { configuredProfile, REBUILD_STATUS_KEY, type RebuildProfile } from '../../../core/retrieval-rebuild/profile.ts';
import { readReadiness } from '../../../core/retrieval-rebuild/inventory.ts';

/** Emitted only with a database connection (doctor skips it otherwise). */
export async function computeRetrievalReadinessCheck(engine: BrainEngine): Promise<Check> {
  const name = 'retrieval_readiness';
  try {
    let profile: RebuildProfile | null = null;
    try { profile = await configuredProfile(engine); } catch { profile = null; }
    const readiness = await readReadiness(engine, profile);
    let rebuild: Record<string, unknown> | null = null;
    try { const raw = await engine.getConfig(REBUILD_STATUS_KEY); rebuild = raw ? JSON.parse(raw) : null; } catch { rebuild = null; }
    const adoption = rebuild ? ` Last rebuild window: adoption ${rebuild.adoption_enabled ? 'ON' : 'off'}, adopted ${rebuild.adopted_chunks ?? 0}, re-embedded ${rebuild.reembedded_chunks ?? 0}, complete=${rebuild.complete === true}.` : '';
    const details = { ...readiness, rebuild };
    const otherPending = Object.entries(readiness.pending_jobs_by_reason).filter(([r]) => r !== 'protocol_activation').reduce((n, [, c]) => n + c, 0);
    if (readiness.pending_activation > 0) return { name, status: 'fail', details,
      message: `Retrieval NOT ready: ${readiness.pending_activation} page(s) await the post-migration rebuild (run gbrain retrieval-rebuild plan/run).${adoption}` };
    // Ordinary async embedding backlog is reported by the embedding checks; it
    // fails here only once a rebuild has been recorded for this brain.
    if (rebuild && !profile) return { name, status: 'warn', details, message: `No embedding profile is configured; rebuilt vectors cannot be verified.${adoption}` };
    if (rebuild && readiness.unverified_chunks) return { name, status: 'fail', details,
      message: `Retrieval NOT ready: ${readiness.unverified_chunks} chunk(s) on ${readiness.pages_missing_vectors} page(s) lack a verified ${readiness.vectors_checked_against} vector.${adoption}` };
    const queued = otherPending || readiness.unsealed_markdown_pages ? ` Ordinary projection work queued: ${otherPending} job(s), ${readiness.unsealed_markdown_pages} unsealed page(s).` : '';
    const vectors = profile ? ` ${readiness.verified_chunks}/${readiness.sealed_chunks} sealed chunk(s) carry a verified ${readiness.vectors_checked_against} vector.` : '';
    return { name, status: 'ok', details, message: `No post-migration retrieval backlog.${vectors}${queued}${adoption}` };
  } catch (error) {
    return { name, status: 'fail', message: `Retrieval readiness proof failed: ${error instanceof Error ? error.message : String(error)}` };
  }
}
