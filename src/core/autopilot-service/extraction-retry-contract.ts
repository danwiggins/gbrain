/** Pure original replacement input contract; no engine, provider or authority. */
import { OperationError } from '../ops/contract.ts';
import { requireUuid } from '../persistence/digest.ts';
import type { ExtractionReplacementInput } from './extraction-contract.ts';

const invalid = (): never => { throw new OperationError('invalid_params', 'Replacement requires two distinct original request UUIDs.'); };
export function originalReplacementInput(raw: ExtractionReplacementInput): Readonly<ExtractionReplacementInput> {
  try {
    if (!raw || typeof raw !== 'object' || Array.isArray(raw)
      || ![null, Object.prototype].includes(Object.getPrototypeOf(raw))) return invalid();
    const keys = Reflect.ownKeys(raw);
    if (keys.length !== 2 || keys.some(key => typeof key !== 'string')
      || keys.sort().join(',') !== 'newRequestId,previousRequestId') return invalid();
    const fields = Object.getOwnPropertyDescriptors(raw);
    if (Object.values(fields).some(field => !field.enumerable || !('value' in field)
      || typeof field.value !== 'string' || field.value.length !== 36)) return invalid();
    const previousValue = fields.previousRequestId.value;
    const newValue = fields.newRequestId.value;
    if (typeof previousValue !== 'string' || typeof newValue !== 'string') return invalid();
    const previousRequestId = requireUuid(previousValue);
    const newRequestId = requireUuid(newValue);
    if (previousRequestId === newRequestId) return invalid();
    return Object.freeze({ previousRequestId, newRequestId });
  } catch (error) {
    if (error instanceof OperationError) throw error;
    return invalid(); // reflection/Proxy faults never leak an untyped transport error
  }
}
