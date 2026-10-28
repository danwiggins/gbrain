/** Release policy for parked tasks: 60 s base, doubling per identical consecutive reason up to 1 h; last 20 trail entries. */
export const PARK_BASE_MS = 60_000;
export const PARK_REPEAT = Object.freeze({ maxMs: 3_600_000, keep: 20 });
/** A retained native task awaiting its original work; never a successful completion. */
export class WorkerTaskParkedError extends Error {
  readonly reason: string;
  constructor(reason = 'native_work_pending') {
    const bounded = /^[a-z][a-z0-9_-]{0,79}$/.test(reason) ? reason : 'native_work_pending';
    super(`Protected native task parked: ${bounded}`);
    this.name = 'WorkerTaskParkedError';
    this.reason = bounded;
  }
}
