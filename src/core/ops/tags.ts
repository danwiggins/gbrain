/**
 * Tags operation cluster â€” pure move from operations.ts (v0.46.x tranche 1).
 * Op consts stay module-private; `tagsOperations` below lists them in
 * EXACTLY the order they appear in the canonical `operations` array in
 * ../operations.ts. Never import from '../operations.ts' here (cycle).
 */

import { OperationError, type Operation, type OperationContext, type ParamDef } from './contract.ts';
import { enforceClientSlugFence, sourceScopeOpts } from './context.ts';
import { pageMutationSource, submitPageMutation } from '../persistence/page-mutations.ts';
import { PAGE_MUTATION_PARAMS, WRITE_REQUEST_PARAM } from '../persistence/params.ts';
import { parseMutationPrecondition } from '../persistence/preconditions.ts';

// --- Tags ---

const TAG_MUTATION_PARAMS: Record<string, ParamDef> = {
  source_id: PAGE_MUTATION_PARAMS.source_id,
  expected_revision: {
    type: 'string',
    description: 'Optional exact page revision. Supply the validated predecessor revision for conditional aggregate writes and preserve it on replay. Omit only for legacy semantic tag merging.',
  },
};

function validateTagMutation(ctx: OperationContext, p: Record<string, unknown>, operation: string): void {
  // Only omission selects ambient routing or legacy semantic merging. An
  // explicitly malformed binding must never become an unconditional write.
  for (const key of ['source_id', 'expected_revision']) {
    if (Object.prototype.hasOwnProperty.call(p, key) && (typeof p[key] !== 'string' || p[key] === '')) {
      throw new OperationError('invalid_params', `${operation}: ${key} must be a concrete string when supplied.`);
    }
  }
  pageMutationSource(ctx, p, operation);
  parseMutationPrecondition(p);
}

const add_tag: Operation = {
  name: 'add_tag',
  description: 'Add tag to page',
  params: {
    request_id: WRITE_REQUEST_PARAM,
    ...TAG_MUTATION_PARAMS,
    slug: { type: 'string', required: true, description: "Slug of the page to tag, e.g. 'people/alice-example'." },
    tag: { type: 'string', required: true, description: "Tag to add â€” a plain string like 'founder' or 'follow-up', not a slug." },
  },
  mutating: true,
  scope: 'write',
  handler: async (ctx, p) => {
    validateTagMutation(ctx, p, 'add_tag');
    enforceClientSlugFence(ctx, p.slug as string, 'add_tag');
    if (ctx.dryRun) return { dry_run: true, action: 'add_tag', slug: p.slug, tag: p.tag };
    return submitPageMutation(ctx, { operation: 'add_tag', params: p });
  },
  cliHints: { name: 'tag', positional: ['slug', 'tag'] },
};

const remove_tag: Operation = {
  name: 'remove_tag',
  description: 'Remove tag from page',
  params: {
    request_id: WRITE_REQUEST_PARAM,
    ...TAG_MUTATION_PARAMS,
    slug: { type: 'string', required: true, description: 'Slug of the page to untag.' },
    tag: { type: 'string', required: true, description: 'Tag to remove (exact match against the tags get_tags returns).' },
  },
  mutating: true,
  scope: 'write',
  handler: async (ctx, p) => {
    validateTagMutation(ctx, p, 'remove_tag');
    enforceClientSlugFence(ctx, p.slug as string, 'remove_tag');
    if (ctx.dryRun) return { dry_run: true, action: 'remove_tag', slug: p.slug, tag: p.tag };
    return submitPageMutation(ctx, { operation: 'remove_tag', params: p });
  },
  cliHints: { name: 'untag', positional: ['slug', 'tag'] },
};

const get_tags: Operation = {
  name: 'get_tags',
  description: 'List tags for a page',
  params: {
    slug: { type: 'string', required: true, description: 'Slug of the page whose tags to list.' },
  },
  handler: async (ctx, p) => {
    // #2200: route through sourceScopeOpts so a federated read grant
    // (ctx.auth.allowedSources) reaches the engine, not just scalar ctx.sourceId.
    // Was `ctx.sourceId ? {sourceId} : {}` â€” a federated client got '{}' â†’
    // engine fell back to 'default' (functionality gap + cross-source leak).
    const sourceOpts = sourceScopeOpts(ctx);
    return ctx.engine.getTags(p.slug as string, sourceOpts);
  },
  scope: 'read',
  cliHints: { name: 'tags', positional: ['slug'] },
};


// Ops in EXACTLY the canonical `operations` array order.
export const tagsOperations: Operation[] = [add_tag, remove_tag, get_tags];
