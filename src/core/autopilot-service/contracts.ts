/** Private, default-off control API. No engine, SQL, credential or caller authority is returned. */
export interface RequiredPublication {
  requestId: string;
  operation: string;
  slug: string;
  sourceIncarnation: string;
  intentDigest: string;
}
export interface TaskPolicy {
  name: string;
  requiresPublication: boolean;
  publicationOperations: readonly string[];
}
/** Supplied by the protected owner configuration, never a request body. */
export interface ServiceApproval {
  clientId: string;
  sourceId: string;
  roles: readonly ('scheduler' | 'worker')[];
  tasks: readonly TaskPolicy[];
}
export interface ScheduleInput {
  requestId: string;
  task: string;
  input: Record<string, unknown>;
  publications: readonly RequiredPublication[];
}
export interface Lease {
  jobId: number;
  generation: string;
  token: string;
}
export interface ServiceJob {
  id: number;
  requestId: string;
  task: string;
  sourceId: string;
  sourceIncarnation: string;
  state: string;
  input: Record<string, unknown>;
  publications: readonly RequiredPublication[];
  lease?: Lease;
}
export interface AutopilotControlService {
  schedule(bearer: string, input: ScheduleInput): Promise<ServiceJob>;
  claim(bearer: string): Promise<ServiceJob | null>;
  renew(bearer: string, lease: Lease): Promise<ServiceJob>;
  progress(bearer: string, lease: Lease, value: Record<string, unknown>): Promise<ServiceJob>;
  complete(bearer: string, lease: Lease): Promise<ServiceJob>;
  fail(bearer: string, lease: Lease, code: 'handler_failed' | 'deadline' | 'cancelled'): Promise<ServiceJob>;
  status(bearer: string, requestId: string): Promise<ServiceJob | null>;
}
