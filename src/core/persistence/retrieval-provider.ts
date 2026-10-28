import { embed, getEmbeddingDimensions, getEmbeddingModel, getCurrentBudgetTracker } from '../ai/gateway.ts';
import { BudgetExhausted } from '../budget/budget-tracker.ts';
import type { embedBatch } from '../embedding.ts';
import type { ProjectionSnapshot } from '../page-state/projections.ts';
import { OperationError } from '../ops/contract.ts';

/** The real native gateway path, under the existing source job's ALS tracker.
 * This binds the requested/resolved native route; it is not vendor attestation.
 * The gateway has no embedding fallback chain. Every subbatch gets the exact
 * captured provider:model and dimensions, including after async scheduling. */
export function nativeMaintenanceEmbedding(prepared: Pick<ProjectionSnapshot, 'embeddingModel' | 'embeddingDimensions'>,
  hooks: { beforeSend?: (texts: number) => Promise<void>; onSend?: (texts: number) => void } = {}) {
  const tracker = getCurrentBudgetTracker();
  if (!tracker) throw new OperationError('maintenance_job_budget_required', 'Maintenance provider work requires the existing source-job budget scope.');
  const model = getEmbeddingModel(), dimensions = getEmbeddingDimensions();
  if (!prepared.embeddingModel || prepared.embeddingModel !== model || !Number.isSafeInteger(dimensions) || dimensions < 1
    || prepared.embeddingDimensions !== dimensions) {
    throw new OperationError('embedding_configuration_changed', 'The native embedding route differs from the sealed maintenance projection.');
  }
  const signature = `${model}:${dimensions}`;
  const verify = () => {
    if (getCurrentBudgetTracker() !== tracker || getEmbeddingModel() !== model || getEmbeddingDimensions() !== dimensions) {
      throw new OperationError('embedding_configuration_changed', 'The captured native embedding route or source-job budget changed.');
    }
    // The gateway records even a failed dispatch. Its finally can suppress a
    // final-call overage; never install vectors from such an over-budget call.
    if (tracker.cap !== undefined && tracker.totalSpent > tracker.cap) {
      throw new BudgetExhausted('The maintenance source-job budget was exceeded.', {
        reason: 'cost', spent: tracker.totalSpent, cap: tracker.cap, modelId: model,
      });
    }
  };
  const run: typeof embedBatch = async (texts, options = {}) => {
    verify();
    const vectors: Float32Array[] = [];
    for (let offset = 0; offset < texts.length; offset += 100) {
      verify();
      options.abortSignal?.throwIfAborted();
      const batch = texts.slice(offset, offset + 100);
      const result = await embed(batch, { embeddingModel: model, dimensions,
        inputType: 'document', maxRetries: 0, splitOnTokenLimit: false, beforeSend: hooks.beforeSend, onSend: hooks.onSend, abortSignal: options.abortSignal });
      verify();
      if (result.length !== batch.length || result.some(vector => vector.length !== dimensions
        || Array.from(vector).some(value => !Number.isFinite(value)))) {
        throw new OperationError('embedding_unavailable', 'The native provider returned inconsistent embedding vectors.');
      }
      vectors.push(...result);
      options.onBatchComplete?.(vectors.length, texts.length);
    }
    return vectors;
  };
  return Object.freeze({ signature, model, embed: run, verify });
}
