import { describe, expect, test } from 'bun:test';
import { assertGenericJobDomain, assertGenericJobKey, genericJobDomainSql } from '../src/core/minions/generic-domain.ts';
import { EXTRACTION_OWNER_QUEUE, EXTRACTION_OWNER_KIND, EXTRACTION_OWNER_EVENT_KEY_PREFIX, EXTRACTION_OWNER_DOMAIN_KEY_PREFIX } from '../src/core/autopilot-service/extraction-contract.ts';
import { MinionQueue } from '../src/core/minions/queue.ts';
import type { BrainEngine } from '../src/core/engine.ts';
import { parseSubmissionAuthority } from '../src/core/minions/submission-authority.ts';

describe('generic queue domain is separate from execution authority', () => {
  test('either reserved dimension refuses, including inconsistent legacy rows', () => {
    for (const queue of ['autopilot-service-v1', 'autopilot-extraction-v1', 'autopilot-extraction-children-v1', EXTRACTION_OWNER_QUEUE]) {
      for (const submission_authority of [null, { version: 1, kind: 'application' }, { version: 1, kind: 'unknown' }]) {
        expect(() => assertGenericJobDomain({ queue, submission_authority })).toThrow();
      }
    }
    for (const kind of ['autopilot_service', 'autopilot_extraction', 'autopilot_extraction_child', EXTRACTION_OWNER_KIND]) {
      for (const authority of [{ version: 1, kind }, JSON.stringify({ version: 1, kind })]) {
        expect(() => assertGenericJobDomain({ queue: 'default', submission_authority: authority })).toThrow();
      }
      expect(parseSubmissionAuthority({ version: 1, kind })).toBeNull();
    }
  });

  test('private global key prefixes refuse before generic admission uses a database', async () => {
    const noSql = new Proxy({} as BrainEngine, { get() { throw new Error('No SQL or transaction may precede the private key fence'); } });
    for (const prefix of [EXTRACTION_OWNER_EVENT_KEY_PREFIX, EXTRACTION_OWNER_DOMAIN_KEY_PREFIX]) {
      for (const key of [prefix, `${prefix}fixture`]) {
        expect(() => assertGenericJobKey(key)).toThrow();
        await expect(new MinionQueue(noSql).add('fixture', {}, { idempotency_key: key }))
          .rejects.toMatchObject({ code: 'permission_denied' });
      }
    }
    for (const key of [undefined, '', 'generic:fixture', `${EXTRACTION_OWNER_QUEUE}:eventual`]) {
      expect(() => assertGenericJobKey(key)).not.toThrow();
    }
  });

  test('generic domain does not authorize missing or unknown legacy authority', () => {
    for (const submission_authority of [null, { version: 1, kind: 'unknown' }]) {
      expect(() => assertGenericJobDomain({ queue: 'default', submission_authority })).not.toThrow();
      expect(parseSubmissionAuthority(submission_authority)).toBeNull();
    }
    expect(() => assertGenericJobDomain({ queue: 'dream-inline-fixture', submission_authority: { version: 1, kind: 'application' } })).not.toThrow();
  });

  test('SQL aliases are internal and cannot introduce caller SQL', () => {
    expect(genericJobDomainSql('job')).toContain("job.submission_authority->>'kind'");
    expect(genericJobDomainSql()).toContain('minion_jobs.queue');
    expect(genericJobDomainSql()).toContain(`'${EXTRACTION_OWNER_QUEUE}'`);
    expect(genericJobDomainSql()).toContain(`'${EXTRACTION_OWNER_KIND}'`);
    for (const alias of ['x; DROP TABLE minion_jobs', 'x.y', '', 'x--']) {
      expect(() => genericJobDomainSql(alias)).toThrow();
    }
  });
});

test('renewal validates and CASes the original object on the direct route with the original abort signal', async () => {
  const controller = new AbortController();
  const original = { version: 1, kind: 'application', retainedMetadata: 'original' };
  const direct: Array<{ sql: string; params: unknown[] | undefined; signal: AbortSignal | undefined }> = [];
  const engine = {
    executeRaw: async () => { throw new Error('Renewal must not enter the pooled route'); },
    executeRawDirect: async (sql: string, params?: unknown[], opts?: { signal?: AbortSignal }) => {
      direct.push({ sql, params, signal: opts?.signal });
      if (sql.startsWith('SELECT queue, submission_authority, jsonb_typeof(submission_authority) AS authority_type')) {
        return [{ queue: 'default', authority_type: 'object', submission_authority: original }];
      }
      if (sql.startsWith('UPDATE minion_jobs SET lock_until')) return [{ id: 7 }];
      throw new Error('Unexpected renewal SQL');
    },
  } as unknown as BrainEngine;
  expect(await new MinionQueue(engine).renewLock(7, 'original-token', 1000, { signal: controller.signal })).toBe(true);
  expect(direct).toHaveLength(2);
  expect(direct.every(call => call.signal === controller.signal)).toBe(true);
  expect(direct[1].params).toEqual([1000, 7, 'original-token', original, 'default']);
  expect(direct[1].sql).toContain('submission_authority = $4::jsonb');
  expect(direct[1].sql).toContain('queue = $5');
});
