/**
 * The CURRENT calibration profile of a (source, holder), shared by the profile
 * readers (getLatestProfile) and the protected calibration_profile adapter.
 *
 * The protected adapter keeps at most one profile per scorecard digest and
 * indexes digest -> profile id in a reserved extract_atoms_transcript_state row
 * (`gbrain-protected-calibration-profile:<holder>`, fail_count = profile id). A
 * `cached` run reuses an OLDER row and refreshes that index row's updated_at, so
 * "newest generated_at" alone would show a stale profile. The current profile is
 * the one with the latest of its own generated_at and its index row's updated_at
 * (ties: highest id). Rows the adapter never indexed (legacy cycle writes) order
 * by generated_at exactly as before.
 */
export const PROFILE_INDEX_PREFIX = 'gbrain-protected-calibration-profile:';
export const profileIndexKey = (holder: string) => `${PROFILE_INDEX_PREFIX}${holder}`;

/** LEFT JOIN of the index rows naming each profile (alias `cpx`) onto `alias`. */
export function currentProfileJoinSql(alias: string): string {
  return `LEFT JOIN LATERAL (SELECT max(x.updated_at) AS indexed_at FROM extract_atoms_transcript_state x
      WHERE x.source_id=${alias}.source_id AND x.file_path='${PROFILE_INDEX_PREFIX}' || ${alias}.holder AND x.fail_count=${alias}.id) cpx ON TRUE`;
}
/** ORDER BY selecting the current profile first. */
export function currentProfileOrderSql(alias: string): string {
  return `GREATEST(${alias}.generated_at, COALESCE(cpx.indexed_at, ${alias}.generated_at)) DESC, ${alias}.id DESC`;
}
