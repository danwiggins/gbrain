/** Native snapshot metadata. No DDL, row writes, provider calls or credentials. */
import type { BrainEngine } from '../engine.ts';
import { digest } from './digest.ts';
import { NativeRecoveryUnqualified, NATIVE_RECOVERY_SCHEMA, recoveryTablesFor, type RecoveryEngine } from './recovery-inventory.ts';

// Catalog scope is intentionally wider than the 80 source-known engine tables:
// provider/extension tables, sequences, views, policies and routines remain
// explicit. This query does not claim their data or external blobs are covered.
export const NATIVE_RECOVERY_CATALOG_SQL = `SELECT jsonb_build_object(
 'schema',(SELECT value FROM public.config WHERE key='version'),
 'brainId',(SELECT brain_id::text FROM public.persistence_brain WHERE singleton=1),
 'isolation',current_setting('transaction_isolation'),'readOnly',current_setting('transaction_read_only'),
 'snapshot',txid_current_snapshot()::text,
 'capturedAt',to_char(statement_timestamp() AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'),
 'serverVersion',current_setting('server_version_num'),
 'schemas',(SELECT COALESCE(jsonb_agg(to_jsonb(s) ORDER BY s.name),'[]'::jsonb) FROM (
   SELECT nspname AS name,pg_get_userbyid(nspowner) AS owner,nspacl::text AS acl FROM pg_namespace
   WHERE nspname<>'information_schema' AND left(nspname,3)<>'pg_'
 ) s),
 'defaultAcls',(SELECT COALESCE(jsonb_agg(to_jsonb(a) ORDER BY a.role,a.schema,a.kind),'[]'::jsonb) FROM (
   SELECT pg_get_userbyid(d.defaclrole) AS role,n.nspname AS schema,d.defaclobjtype::text AS kind,d.defaclacl::text AS acl
   FROM pg_default_acl d LEFT JOIN pg_namespace n ON n.oid=d.defaclnamespace
 ) a),
 'extensions',(SELECT COALESCE(jsonb_agg(to_jsonb(x) ORDER BY x.name),'[]'::jsonb) FROM
   (SELECT e.extname AS name,e.extversion AS version,n.nspname AS schema FROM pg_extension e
    JOIN pg_namespace n ON n.oid=e.extnamespace) x),
 'relations',(SELECT COALESCE(jsonb_agg(to_jsonb(r) ORDER BY r.schema,r.name),'[]'::jsonb) FROM (
   SELECT n.nspname AS schema,c.relname AS name,c.relkind::text AS kind,
     pg_get_userbyid(n.nspowner) AS "schemaOwner",pg_get_userbyid(c.relowner) AS owner,
     c.relrowsecurity AS "rowSecurity",c.relforcerowsecurity AS "forceRowSecurity",c.relacl::text AS acl,
     (SELECT e.extname FROM pg_depend d JOIN pg_extension e ON e.oid=d.refobjid
       WHERE d.classid='pg_class'::regclass AND d.objid=c.oid AND d.deptype='e' LIMIT 1) AS extension,
     CASE WHEN c.relkind IN ('v','m') THEN pg_get_viewdef(c.oid,true) ELSE NULL END AS "viewDefinition",
     (SELECT COALESCE(jsonb_agg(jsonb_build_object('name',a.attname,'type',format_type(a.atttypid,a.atttypmod),
       'notNull',a.attnotnull,'identity',a.attidentity::text,'generated',a.attgenerated::text,
       'default',pg_get_expr(d.adbin,d.adrelid)) ORDER BY a.attnum),'[]'::jsonb)
       FROM pg_attribute a LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
       WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped) AS columns,
     (SELECT COALESCE(jsonb_agg(jsonb_build_object('name',k.conname,'kind',k.contype::text,
       'definition',pg_get_constraintdef(k.oid,true),'deferrable',k.condeferrable,'initiallyDeferred',k.condeferred,
       'targetSchema',rn.nspname,'targetTable',rc.relname) ORDER BY k.conname),'[]'::jsonb)
       FROM pg_constraint k LEFT JOIN pg_class rc ON rc.oid=k.confrelid LEFT JOIN pg_namespace rn ON rn.oid=rc.relnamespace
       WHERE k.conrelid=c.oid) AS constraints,
     (SELECT COALESCE(jsonb_agg(pg_get_indexdef(i.indexrelid) ORDER BY ic.relname),'[]'::jsonb)
       FROM pg_index i JOIN pg_class ic ON ic.oid=i.indexrelid WHERE i.indrelid=c.oid) AS indexes,
     (SELECT COALESCE(jsonb_agg(pg_get_triggerdef(t.oid,true) ORDER BY t.tgname),'[]'::jsonb)
       FROM pg_trigger t WHERE t.tgrelid=c.oid AND NOT t.tgisinternal) AS triggers,
     (SELECT COALESCE(jsonb_agg(to_jsonb(p) ORDER BY p.policyname),'[]'::jsonb)
       FROM pg_policies p WHERE p.schemaname=n.nspname AND p.tablename=c.relname) AS policies
   FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
   WHERE c.relkind IN ('r','p','v','m','S','f') AND n.nspname<>'information_schema'
     AND left(n.nspname,3)<>'pg_'
 ) r),
 'routines',(SELECT COALESCE(jsonb_agg(to_jsonb(f) ORDER BY f.schema,f.name,f.arguments),'[]'::jsonb) FROM (
   SELECT n.nspname AS schema,p.proname AS name,pg_get_function_identity_arguments(p.oid) AS arguments,
     pg_get_userbyid(p.proowner) AS owner,p.proacl::text AS acl,pg_get_functiondef(p.oid) AS definition
   FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
   WHERE p.prokind IN ('f','p','w') AND n.nspname<>'information_schema' AND left(n.nspname,3)<>'pg_'
 ) f),
 'types',(SELECT COALESCE(jsonb_agg(to_jsonb(t) ORDER BY t.schema,t.name),'[]'::jsonb) FROM (
   SELECT n.nspname AS schema,t.typname AS name,t.typtype::text AS kind,pg_get_userbyid(t.typowner) AS owner,
     CASE WHEN t.typbasetype=0 THEN NULL ELSE format_type(t.typbasetype,t.typtypmod) END AS "baseType",
     t.typnotnull AS "notNull",t.typdefault AS "default",
     (SELECT COALESCE(jsonb_agg(e.enumlabel ORDER BY e.enumsortorder),'[]'::jsonb) FROM pg_enum e WHERE e.enumtypid=t.oid) AS labels,
     (SELECT COALESCE(jsonb_agg(pg_get_constraintdef(c.oid,true) ORDER BY c.conname),'[]'::jsonb)
       FROM pg_constraint c WHERE c.contypid=t.oid) AS constraints
   FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace
   WHERE n.nspname<>'information_schema' AND left(n.nspname,3)<>'pg_'
 ) t),
 'roles',(SELECT COALESCE(jsonb_agg(to_jsonb(r) ORDER BY r.name),'[]'::jsonb) FROM (
   SELECT rolname AS name,rolsuper AS superuser,rolinherit AS inherit,rolcreaterole AS "createRole",
     rolcreatedb AS "createDatabase",rolcanlogin AS "canLogin",rolreplication AS replication,
     rolbypassrls AS "bypassRls",rolconnlimit AS "connectionLimit",rolvaliduntil AS "validUntil" FROM pg_roles
 ) r),
 'memberships',(SELECT COALESCE(jsonb_agg(to_jsonb(m) ORDER BY m.role,m.member,m.grantor),'[]'::jsonb) FROM (
   SELECT pg_get_userbyid(a.roleid) AS role,pg_get_userbyid(a.member) AS member,pg_get_userbyid(a.grantor) AS grantor,
     a.admin_option AS admin,to_jsonb(a)->'inherit_option' AS inherit,to_jsonb(a)->'set_option' AS set
   FROM pg_auth_members a
 ) m)
)::text AS catalog`;

export interface RecoveryRelation {
  schema: string;
  name: string;
  kind: 'r' | 'p' | 'v' | 'm' | 'S' | 'f';
  owner: string;
  schemaOwner: string;
  extension: string | null;
  columns: Array<{ name: string; type: string; notNull: boolean; identity: string; generated: string; default: string | null }>;
  constraints: unknown[];
  indexes: string[];
  triggers: string[];
  policies: unknown[];
  [key: string]: unknown;
}
export interface NativeRecoveryCatalog {
  schema: string;
  brainId: string;
  isolation: string;
  readOnly: string;
  snapshot: string;
  capturedAt: string;
  serverVersion: string;
  extensions: unknown[];
  schemas: unknown[];
  defaultAcls: unknown[];
  relations: RecoveryRelation[];
  routines: unknown[];
  types: unknown[];
  roles: unknown[];
  memberships: unknown[];
}
function refuse(): never { throw new NativeRecoveryUnqualified('The complete native recovery catalog is not qualified.'); }
function identifier(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0 && Buffer.byteLength(value) <= 63 && !value.includes('\0');
}
export function parseNativeRecoveryCatalog(text: unknown): NativeRecoveryCatalog {
  if (typeof text !== 'string' || Buffer.byteLength(text) > 8 * 1024 * 1024) refuse();
  let raw: unknown; try { raw = JSON.parse(text); } catch { refuse(); }
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) refuse();
  const value = raw as NativeRecoveryCatalog;
  const keys = ['schema','brainId','isolation','readOnly','snapshot','capturedAt','serverVersion','extensions','schemas','defaultAcls','relations','routines','types','roles','memberships'];
  if (Object.keys(value).sort().join(',') !== keys.sort().join(',') || value.schema !== NATIVE_RECOVERY_SCHEMA
    || value.isolation !== 'repeatable read' || value.readOnly !== 'on'
    || typeof value.brainId !== 'string' || !/^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/.test(value.brainId)
    || typeof value.snapshot !== 'string' || !value.snapshot || value.snapshot.length > 1_048_576
    || typeof value.capturedAt !== 'string' || !value.capturedAt || typeof value.serverVersion !== 'string'
    || !/^[0-9]{5,6}$/.test(value.serverVersion) || !Array.isArray(value.extensions)
    || !Array.isArray(value.schemas) || !Array.isArray(value.defaultAcls)
    || !Array.isArray(value.relations) || !value.relations.length || value.relations.length > 10_000
    || !Array.isArray(value.routines) || !Array.isArray(value.types) || !Array.isArray(value.roles) || !Array.isArray(value.memberships)) refuse();
  const names = new Set<string>();
  for (const relation of value.relations) {
    if (!relation || typeof relation !== 'object' || Array.isArray(relation)
      || !identifier(relation.schema) || !identifier(relation.name) || !identifier(relation.owner) || !identifier(relation.schemaOwner)
      || !['r','p','v','m','S','f'].includes(relation.kind) || relation.extension !== null && !identifier(relation.extension)
      || !Array.isArray(relation.columns) || !Array.isArray(relation.constraints) || !Array.isArray(relation.policies)
      || !Array.isArray(relation.indexes) || relation.indexes.some(x => typeof x !== 'string')
      || !Array.isArray(relation.triggers) || relation.triggers.some(x => typeof x !== 'string')) refuse();
    const key = JSON.stringify([relation.schema, relation.name]);
    if (names.has(key)) refuse(); names.add(key);
    const columns = new Set<string>();
    for (const column of relation.columns) {
      if (!column || !identifier(column.name) || typeof column.type !== 'string' || !column.type
        || typeof column.notNull !== 'boolean' || typeof column.identity !== 'string' || typeof column.generated !== 'string'
        || column.default !== null && typeof column.default !== 'string' || columns.has(column.name)) refuse();
      columns.add(column.name);
    }
  }
  return value;
}
/** Caller must establish a real read-only repeatable-read transaction first. */
export async function captureNativeRecoveryCatalog(tx: Pick<BrainEngine, 'executeRaw'>): Promise<NativeRecoveryCatalog> {
  const rows = await tx.executeRaw<{ catalog: unknown }>(NATIVE_RECOVERY_CATALOG_SQL);
  if (!Array.isArray(rows) || rows.length !== 1) refuse();
  return parseNativeRecoveryCatalog(rows[0].catalog);
}
/** Snapshot time/brain/transaction identifiers are separate bindings, not DDL. */
export function recoveryCatalogFingerprint(catalog: NativeRecoveryCatalog): string {
  return digest({ schema: catalog.schema, serverVersion: catalog.serverVersion, extensions: catalog.extensions,
    relations: catalog.relations, routines: catalog.routines, types: catalog.types,
    schemas: catalog.schemas, defaultAcls: catalog.defaultAcls });
}
export function recoveryStorageCoverage(catalog: NativeRecoveryCatalog, kind: RecoveryEngine) {
  const engine = new Set(recoveryTablesFor(kind).map(row => row.table));
  const tables = catalog.relations.filter(row => ['r','p','m','f'].includes(row.kind));
  const engineTables = tables.filter(row => row.schema === 'public' && engine.has(row.name));
  const otherTables = tables.filter(row => row.schema !== 'public' || !engine.has(row.name));
  return {
    engineTables: engineTables.map(row => ({ schema: row.schema, table: row.name })),
    otherTables: otherTables.map(row => ({ schema: row.schema, table: row.name, owner: row.owner, extension: row.extension })),
    missingEngineTables: [...engine].filter(name => !engineTables.some(row => row.name === name)),
    sequences: catalog.relations.filter(row => row.kind === 'S').map(row => ({ schema: row.schema, name: row.name })),
    foreignTables: tables.filter(row => row.kind === 'f').map(row => ({ schema: row.schema, name: row.name })),
    // Classification is diagnostic. Provider/extension storage still needs its
    // explicit data/blob adapter; neither omission nor automatic import is safe.
    servingFenced: true as const,
  };
}
