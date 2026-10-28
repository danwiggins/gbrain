/**
 * Released-parked protected jobs (WorkerTaskParkedError → releaseLeaseFullJob):
 * a bounded park trail and exponential backoff for a repeated identical reason.
 * A permanently refused job (e.g. unmigrated real work) would otherwise append
 * its message to `stacktrace` and be re-claimed every minute forever.
 *
 * SQL fragments for the UPDATE in releaseLeaseFullJob, where $1 is the error
 * text and $2 the base backoff in ms. Only integer constants are interpolated.
 */
export interface ParkRepeat { readonly maxMs: number; readonly keep: number; }

const int = (n: number) => { if (!Number.isSafeInteger(n) || n < 1) throw new TypeError('Invalid park repeat bound.'); return n; };
const trail = `jsonb_array_elements(CASE WHEN jsonb_typeof(stacktrace)='array' THEN stacktrace ELSE '[]'::jsonb END)`;

/** The trail with $1 appended, keeping only the newest `keep` entries. */
export function parkTrailSql(r: ParkRepeat): string {
  return `(SELECT COALESCE(jsonb_agg(t.e ORDER BY t.o), '[]'::jsonb) FROM (SELECT x.e, x.o FROM jsonb_array_elements(
    (CASE WHEN jsonb_typeof(stacktrace)='array' THEN stacktrace ELSE '[]'::jsonb END) || to_jsonb($1::text)) WITH ORDINALITY AS x(e,o)
    ORDER BY x.o DESC LIMIT ${int(r.keep)}) t)`;
}
/** $2 · 2^n ms, capped at maxMs, where n = trailing trail entries identical to $1 (consecutive repeats). */
export function parkDelayMsSql(r: ParkRepeat): string {
  return `LEAST(${int(r.maxMs)}::double precision, $2::double precision * power(2, LEAST(30, (SELECT count(*) FROM ${trail}
    WITH ORDINALITY AS a(e,o) WHERE a.o > COALESCE((SELECT max(b.o) FROM ${trail} WITH ORDINALITY AS b(e,o)
    WHERE b.e IS DISTINCT FROM to_jsonb($1::text)), 0)))))`;
}
