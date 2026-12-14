/** @jest-environment node */
import { formatRunRetryPolicy } from './helpers';

const getRun = (retry: IJobSpec['retry']) => ({ jobs: [{ job_spec: { retry } }] }) as unknown as IRun;

describe('formatRunRetryPolicy', () => {
    test('formats the events and the duration', () => {
        expect(formatRunRetryPolicy(getRun({ on_events: ['no-capacity', 'error'], duration: 5400 }))).toBe(
            'no-capacity, error for 1 hour 30 minutes',
        );
    });

    test('returns null if the run is not retried', () => {
        expect(formatRunRetryPolicy(getRun(null))).toBeNull();
        expect(formatRunRetryPolicy({ jobs: [] } as unknown as IRun)).toBeNull();
    });
});
