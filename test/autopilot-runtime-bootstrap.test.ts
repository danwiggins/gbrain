import { expect, test } from 'bun:test';
import type { BrainEngine } from '../src/core/engine.ts';
import type { GBrainConfig } from '../src/core/config.ts';
import { registerAutopilotFactBootstrap, ensureAutopilotFactBootstrap } from '../src/core/autopilot-service/runtime-bootstrap.ts';

const config = { engine: 'pglite' } as GBrainConfig;
// This suite proves only lifecycle identity/single-flight, not native authorization.
test('bootstrap is isolated per exact engine and concurrent preparation awaits one completion', async () => {
  const first = {} as BrainEngine, second = {} as BrainEngine;
  let calls = 0, release!: () => void;
  const gate = new Promise<void>(resolve => { release = resolve; });
  registerAutopilotFactBootstrap(first, async () => { calls++; await gate; });
  const a = ensureAutopilotFactBootstrap(first, config, 'service'), b = ensureAutopilotFactBootstrap(first, config, 'service');
  await ensureAutopilotFactBootstrap(second, config, 'service');
  await Promise.resolve(); expect(calls).toBe(1);
  release(); await Promise.all([a, b]);
  await ensureAutopilotFactBootstrap(first, config, 'service'); expect(calls).toBe(2);
});

test('bootstrap failure is not ready, can be retried and cannot be replaced on a live engine', async () => {
  const engine = {} as BrainEngine; let calls = 0;
  const boot = async () => { if (++calls === 1) throw new Error('synthetic startup failure'); };
  registerAutopilotFactBootstrap(engine, boot);
  registerAutopilotFactBootstrap(engine, boot);
  expect(() => registerAutopilotFactBootstrap(engine, async () => {}))
    .toThrow(expect.objectContaining({ code: 'permission_denied' }));
  await expect(ensureAutopilotFactBootstrap(engine, config, 'service')).rejects.toThrow('synthetic startup failure');
  await ensureAutopilotFactBootstrap(engine, config, 'service'); expect(calls).toBe(2);
});

test('different native principals each receive their own action-level preparation', async () => {
  const engine = {} as BrainEngine, clients: string[] = [];
  registerAutopilotFactBootstrap(engine, async (_config, clientId) => { clients.push(clientId); });
  await Promise.all([ensureAutopilotFactBootstrap(engine, config, 'one'), ensureAutopilotFactBootstrap(engine, config, 'two')]);
  expect(clients.sort()).toEqual(['one', 'two']);
});
