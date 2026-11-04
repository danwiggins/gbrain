/**
 * Operator-window CLI commands on the HOST brain's PostgreSQL engine.
 *
 * Ordinary handlers receive the deployment-runtime facade (createEngine), which
 * denies every non-contract write. A few CLI commands are operator actions by
 * definition (`retrieval-rebuild` spends under an operator window; `config`
 * edits the DB plane): they run on the isolated operator engine for the
 * duration of the command, the same lifecycle `apply-migrations` and `auth`
 * use, and close it. The database writer-guard trigger installed by the
 * runtime is NOT relaxed: canonical-table writes still require the
 * coordinator's GUCs, so this engine cannot publish pages, links or facts.
 *
 * Mounted brains and PGLite keep the engine they were given (a second PGLite
 * handle would contend for the single-writer lock; a mount is not this host's
 * operator plane).
 */
import type { BrainEngine } from '../core/engine.ts';
import { loadConfig, toEngineConfig } from '../core/config.ts';

export const OPERATOR_ENGINE_COMMANDS: ReadonlySet<string> = new Set(['retrieval-rebuild', 'config']);

export async function withHostOperatorEngine<T>(command: string, fallback: BrainEngine, isHost: boolean,
  fn: (engine: BrainEngine) => Promise<T>): Promise<T> {
  if (!OPERATOR_ENGINE_COMMANDS.has(command)) throw new Error(`withHostOperatorEngine: ${command} is not an operator command`);
  const config = isHost ? loadConfig() : null;
  if (!config || (config.engine ?? 'postgres') !== 'postgres' || fallback.kind !== 'postgres') return fn(fallback);
  const { createOperatorEngine } = await import('../core/engine-factory.ts');
  const engineConfig = toEngineConfig(config);
  const operator = await createOperatorEngine(engineConfig);
  await operator.connect(engineConfig);
  try { return await fn(operator); } finally { await operator.disconnect(); }
}
