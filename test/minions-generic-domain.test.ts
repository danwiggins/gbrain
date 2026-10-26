import { describe, expect, test } from 'bun:test';
import { assertGenericJobDomain, genericJobDomainSql } from '../src/core/minions/generic-domain.ts';
import { parseSubmissionAuthority } from '../src/core/minions/submission-authority.ts';

describe('generic queue domain is separate from execution authority', () => {
  test('either reserved dimension refuses, including inconsistent legacy rows', () => {
    for (const queue of ['autopilot-service-v1', 'autopilot-extraction-v1', 'autopilot-extraction-children-v1']) {
      for (const submission_authority of [null, { version: 1, kind: 'application' }, { version: 1, kind: 'unknown' }]) {
        expect(() => assertGenericJobDomain({ queue, submission_authority })).toThrow();
      }
    }
    for (const kind of ['autopilot_service', 'autopilot_extraction', 'autopilot_extraction_child']) {
      for (const authority of [{ version: 1, kind }, JSON.stringify({ version: 1, kind })]) {
        expect(() => assertGenericJobDomain({ queue: 'default', submission_authority: authority })).toThrow();
      }
      expect(parseSubmissionAuthority({ version: 1, kind })).toBeNull();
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
    for (const alias of ['x; DROP TABLE minion_jobs', 'x.y', '', 'x--']) {
      expect(() => genericJobDomainSql(alias)).toThrow();
    }
  });
});
