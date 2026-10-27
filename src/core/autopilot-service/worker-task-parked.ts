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
