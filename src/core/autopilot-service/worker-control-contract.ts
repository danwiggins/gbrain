import type { TaskPolicy } from './contracts.ts';
import type { MinionQueue } from '../minions/queue.ts';
import type { MinionJob } from '../minions/types.ts';
import type { runWaitingTtlTick } from '../minions/admission.ts';
import type { WorkerExtractionResult, WorkerEmbeddingMaintenanceResult } from './worker-extraction-permit.ts';
import type { WorkerPhaseResult } from './worker-phase-contract.ts';
import type { DbLockHandle } from '../db-lock.ts';
import type { AutopilotPauseState } from './autopilot-pause.ts';

/** Protected deployment configuration; never inferred from job data or caller flags. */
export interface WorkerControlApproval {
  version: 1;
  protocol: 'worker-control-v1';
  clientId: string;
  sourceId: string;
  sourceIncarnation: string;
  queues: readonly string[];
  tasks: readonly TaskPolicy[];
}

/** Prepare OUTSIDE transactions. current() performs no IO, refresh, or minting. */
export interface WorkerCredential {
  prepare(): Promise<unknown>;
  current(): string;
}

export interface WorkerStartupInput {
  queue: string;
  registeredNames: readonly string[];
}

export type WorkerStartupState =
  | {
      state: 'ready';
      protocol: 'worker-control-v1';
      bindingDigest: string;
      queue: string;
      supportedNames: readonly string[];
    }
  | {
      state: 'disabled' | 'blocked' | 'unsupported';
      code: string;
    };

/**
 * Finite controls for the existing worker and JobContext. No engine, transaction,
 * SQL, schema initializer, publication authority, or credentials cross this port.
 * A ready handshake is required before claiming work; registered names alone do
 * not approve a task. Completion must verify any required native publications.
 */
export interface WorkerControlPort extends Pick<MinionQueue,
  | 'claim' | 'renewLock' | 'completeJob' | 'failJob' | 'releaseLeaseFullJob'
  | 'cancelJob' | 'handleTimeouts' | 'handleWallClockTimeouts'
  | 'promoteDelayed' | 'handleStalled' | 'updateProgress' | 'updateTokens' | 'readInbox'
> {
  startup(input: WorkerStartupInput): Promise<WorkerStartupState>;
  authorizeExecution(id: number, lockToken: string): Promise<void>;
  runExtraction(id: number, lockToken: string, signal?: AbortSignal, shutdownSignal?: AbortSignal): Promise<WorkerExtractionResult>;
  runEmbeddingMaintenance(id: number, lockToken: string, signal?: AbortSignal, shutdownSignal?: AbortSignal): Promise<WorkerEmbeddingMaintenanceResult>;
  /** autopilot-cycle only: the protected phase adapters of the job's original plan, under this port's pause snapshot. */
  runPhases(id: number, lockToken: string, signal?: AbortSignal, shutdownSignal?: AbortSignal): Promise<WorkerPhaseResult>;
  /** embed-backfill only: D2 source lock for the permit's bound source (hint must match). */
  acquireEmbeddingSourceLock(id: number, lockToken: string, sourceId: string): Promise<DbLockHandle | null>;
  /** embed-backfill only: spend settlement attributed to the permit's OAuth principal. */
  settleEmbeddingSpend(id: number, lockToken: string, spendCents: number): Promise<void>;
  readClaimedJob(id: number, lockToken: string): Promise<MinionJob | null>;
  appendLog(id: number, lockToken: string, message: string | Record<string, unknown>): Promise<void>;
  isActive(id: number, lockToken: string): Promise<boolean>;
  releaseForPause(id: number, lockToken: string): Promise<MinionJob | null>;
  deferQuietHours(id: number, lockToken: string, mode: 'skip' | 'defer'): Promise<MinionJob | null>;
  waitingTtlTick(): ReturnType<typeof runWaitingTtlTick>;
  /** Immutable constructor snapshot of the typed autopilot pause control. */
  autopilotPause(): AutopilotPauseState;
}

/** All mutable JobContext callbacks use the same finite authenticated port. */
export type WorkerJobContextControl = Pick<WorkerControlPort,
  'updateProgress' | 'updateTokens' | 'appendLog' | 'isActive' | 'readInbox' | 'runExtraction' | 'runEmbeddingMaintenance' | 'runPhases'
  | 'acquireEmbeddingSourceLock' | 'settleEmbeddingSpend'>;
