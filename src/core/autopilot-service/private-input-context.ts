import { AsyncLocalStorage } from 'node:async_hooks';
import type { BrainEngine } from '../engine.ts';

// Only the fixed internal get_page call in private-input.ts enters this scope.
// No request field or public operation accepts a scope or callable body.
const reads = new AsyncLocalStorage<{ engine: BrainEngine; sourceId: string; slug: string }>();
export function withPrivateExtractionRead<T>(engine: BrainEngine, sourceId: string, slug: string, read: () => Promise<T>): Promise<T> {
  return reads.run({ engine, sourceId, slug }, read);
}
export function isPrivateExtractionRead(engine: BrainEngine, sourceId: string | undefined, slug: string): boolean {
  const scope = reads.getStore();
  return scope?.engine === engine && scope.sourceId === sourceId && scope.slug === slug;
}
