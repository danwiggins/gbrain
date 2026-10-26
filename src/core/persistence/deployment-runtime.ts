import type { BrainEngine } from '../engine.ts';
import { OperationError } from '../ops/contract.ts';
import { MANAGED_WRITER_GUARD_SQL } from './writer-guard-schema.ts';

// This capability is source-owned. No config, grant, environment or request field
// selects the underlying engine. Only reviewed persistence entrypoints unwrap it.
const runtimeEngines = new WeakMap<BrainEngine, BrainEngine>();
export function persistenceEngine(engine: BrainEngine): BrainEngine { return runtimeEngines.get(engine) ?? engine; }
export function isDeploymentRuntime(engine: BrainEngine): boolean { return runtimeEngines.has(engine); }
export const DEPLOYMENT_READ_METHODS = new Set(["batchLoadEmotionalInputs", "countChunklessPagesWithContent", "countStaleChunks", "countStalePagesForExtraction", "countStaleTakes", "countUnconsolidatedFacts", "discoverOntologyDimensions", "findAnomalies", "findByTitleFuzzy", "findCandidateDuplicates", "findDuplicatePage", "findOntologyConflicts", "findOrphanPages", "findTrajectory", "getAdjacencyBoosts", "getAllConfig", "getAllSlugs", "getBacklinkCounts", "getBacklinks", "getCalibrationCurve", "getCalleesOf", "getCallersOf", "getChunks", "getChunksWithEmbeddings", "getConfig", "getContentFlagsByPageIds", "getContradictionCacheEntry", "getDreamVerdict", "getEdgesByChunk", "getEffectiveDates", "getEmbeddingsByChunkIds", "getFactsHealth", "getFile", "getHealth", "getIngestLog", "getLastSeen", "getLinks", "getOnThisDay", "getOntology", "getPage", "getPageTimestamps", "getRawData", "getRecentSalience", "getSalienceScores", "getScorecard", "getSince", "getStats", "getTags", "getTakeEmbeddings", "getTimeline", "getTimelineForDate", "getUnverifiedExtractionPageIds", "getVersions", "listActiveTakesForPages", "listAllPageRefs", "listAllSources", "listChunklessPagesWithContent", "listConfigKeys", "listCorpusSample", "listEnrichCandidates", "listEvalCandidates", "listEvalCaptureFailures", "listFactsByEntity", "listFactsBySession", "listFactsSince", "listFilesForPage", "listLinkSources", "listPages", "listPrefixSampledPages", "listStaleChunks", "listStalePagesForExtraction", "listStaleTakes", "listSupersessions", "listTakes", "loadContradictionsTrend", "readPageSnapshot", "relationalFanout", "resolveAliases", "resolveSlugWithAlias", "resolveSlugWithAliasDetailed", "resolveSlugs", "searchKeyword", "searchKeywordChunks", "searchTakes", "searchTakesVector", "searchTitles", "searchVector", "sumStaleChunkChars", "traverseGraph", "traversePaths", "traversePathsDetailed"]);
const denied = () => new OperationError('writer_coordinator_required',
  'This runtime writer has no reviewed durable persistence contract.',
  'Use a supported conditional page or memory operation with a retained request_id.');

// Separate trigger names survive ordinary schema replay. Enforcement does not
// depend on the mutable activation flag; topology activation is still explicit.
const requiredGuard = MANAGED_WRITER_GUARD_SQL
  .replace(/gbrain_require_managed_writer/g, 'gbrain_require_deployment_writer')
  .replace(/managed_writer_guard/g, 'deployment_writer_guard')
  .replace(/  IF NOT EXISTS \(SELECT 1 FROM persistence_brain WHERE singleton=1 AND enabled\) THEN[\s\S]*?  END IF;\n/, '')
  .replace("'timeline_entries','sources'", "'timeline_entries','sources','raw_data','page_versions','files','links'")
  .replace("  IF row_data ? 'source_id' THEN", `  IF TG_TABLE_NAME='links' THEN
    allowed := COALESCE(NULLIF(current_setting('gbrain.write_sources',true),''),'[]')::jsonb;
    IF EXISTS (SELECT 1 FROM pages WHERE id IN (
      (row_data->>'from_page_id')::integer,(row_data->>'to_page_id')::integer,
      (old_data->>'from_page_id')::integer,(old_data->>'to_page_id')::integer)
      AND NOT (allowed ? source_id)) THEN
      RAISE EXCEPTION USING ERRCODE='P0001', MESSAGE='writer_coordinator_required: links require coordinated source publication';
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; ELSE RETURN NEW; END IF;
  END IF;
  IF row_data ? 'source_id' THEN`);

async function installGuard(engine: BrainEngine): Promise<void> {
  const [schema] = await engine.executeRaw<{ present: boolean }>("SELECT to_regclass('persistence_brain') IS NOT NULL AS present");
  if (!schema?.present) return; // A fresh engine can only bootstrap its schema.
  if (Number(await engine.getConfig('version')) < 157) throw new OperationError('writer_upgrade_required',
    'The deployment runtime requires the reviewed persistence schema. Use the isolated operator migration lifecycle.');
  // PGLite query() accepts one statement. Both engines expose a reserved raw
  // connection; use individual statements via a single DO block for installation.
  const functionEnd = requiredGuard.indexOf('DO $body$');
  await engine.executeRaw(requiredGuard.slice(0, functionEnd));
  await engine.executeRaw(requiredGuard.slice(functionEnd));
}

/** Compiled ordinary-runtime membrane, applied by every application factory. */
export function deploymentRuntime(engine: BrainEngine): BrainEngine {
  const clones = new WeakMap<BrainEngine, BrainEngine>();
  function wrap(target: BrainEngine, readOnly = false): BrainEngine {
    const prior = clones.get(target); if (prior) return prior;
    const proxy = new Proxy(Object.create(null) as BrainEngine, { get(_facade, key) {
      const actual = target;
      if (key === 'kind') return actual.kind;
      if (key === 'connect') return async (...args: Parameters<BrainEngine['connect']>) => {
        await actual.connect(...args);
        try { await installGuard(actual); } catch (error) { await actual.disconnect(); throw error; }
      };
      if (key === 'initSchema') return async () => { await actual.initSchema(); await installGuard(actual); };
      if (key === 'disconnect') return actual.disconnect.bind(actual);
      if (key === 'reconnect') return async (...args: Parameters<BrainEngine['reconnect']>) => {
        await actual.reconnect(...args); await installGuard(actual);
      };
      if (key === 'executeRaw' || key === 'executeRawDirect') return async (sql: string, params?: unknown[], opts?: { signal?: AbortSignal }) => {
        if (!/^\s*(SELECT|WITH)\b/i.test(sql) || /;\s*\S/.test(sql)
          || /\b(COMMIT|ROLLBACK|ABORT|END|BEGIN|START|SET|RESET|PREPARE|EXECUTE|CALL|DO|COPY|LOAD|DISCARD)\b|set_config/i.test(sql)) throw denied();
        if (opts?.signal?.aborted) throw new DOMException('aborted', 'AbortError');
        // No SQL parser heuristics: PostgreSQL/PGLite enforce the actual statement.
        // The first read fixes READ ONLY before any caller-controlled SQL runs.
        if (readOnly) return actual.executeRaw(sql, params, opts);
        return actual.transaction(async tx => {
          await tx.executeRaw("SET TRANSACTION READ ONLY");
          await tx.executeRaw('SELECT 1');
          return tx.executeRaw(sql, params, opts);
        });
      };
      if (key === 'transaction' || key === 'transactionDirect') return <T>(fn: (tx: BrainEngine) => Promise<T>) =>
        actual[key](async tx => {
          if (!readOnly) { await tx.executeRaw('SET TRANSACTION READ ONLY'); await tx.executeRaw('SELECT 1'); }
          return fn(wrap(tx, true));
        });
      if (key === 'withReservedConnection') return async <T>(fn: (connection: { executeRaw: BrainEngine['executeRaw'] }) => Promise<T>) =>
        fn({ executeRaw: proxy.executeRaw.bind(proxy) });
      if (typeof key === 'string' && (DEPLOYMENT_READ_METHODS.has(key) || ['registerBeforeDisconnect'].includes(key))) {
        const value = Reflect.get(actual, key, actual);
        if (typeof value === 'function') return value.bind(actual);
      }
      // Includes private DB/pool fields and every unreviewed primitive writer.
      if (typeof Reflect.get(actual, key, actual) === 'function') return async () => { throw denied(); };
      return undefined;
    }, set() { return false; }, defineProperty() { return false; }, getPrototypeOf() { return null; }});
    clones.set(target, proxy); runtimeEngines.set(proxy, target); return proxy;
  }
  return wrap(engine);
}
