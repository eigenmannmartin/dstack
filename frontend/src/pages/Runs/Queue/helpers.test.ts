/** @jest-environment node */
import {
    formatDurationSeconds,
    formatRelativeTime,
    formatRetryPolicy,
    formatWaitingDuration,
    getQueueMoveAnchor,
} from './helpers';

const makeQueue = (runNames: string[]) =>
    runNames.map(
        (runName, index) =>
            ({
                position: index + 1,
                priority: 0,
                run: { id: `id-${runName}`, run_spec: { run_name: runName } },
                waiting_since: '2026-12-14T10:00:00+00:00',
            }) as IQueuedRun,
    );

describe('getQueueMoveAnchor', () => {
    const queue = makeQueue(['first', 'second', 'third', 'fourth']);

    test.each([
        ['top', { before_run_name: 'first' }],
        ['up', { before_run_name: 'second' }],
        ['down', { after_run_name: 'fourth' }],
        ['bottom', { after_run_name: 'fourth' }],
    ] as const)('moves a run in the middle of the queue %s', (move, anchor) => {
        expect(getQueueMoveAnchor(queue, 'third', move)).toEqual(anchor);
    });

    test.each(['top', 'up'] as const)('does not move the first run %s', (move) => {
        expect(getQueueMoveAnchor(queue, 'first', move)).toBeNull();
    });

    test.each(['down', 'bottom'] as const)('does not move the last run %s', (move) => {
        expect(getQueueMoveAnchor(queue, 'fourth', move)).toBeNull();
    });

    test('does not move a run that is not in the queue', () => {
        expect(getQueueMoveAnchor(queue, 'started', 'top')).toBeNull();
    });
});

describe('formatDurationSeconds', () => {
    test.each([
        [0, '0s'],
        [45, '45s'],
        [3600, '1h'],
        [5400, '1h 30m'],
        [90061, '1d 1h 1m 1s'],
    ])('formats %d seconds as %s', (seconds, formatted) => {
        expect(formatDurationSeconds(seconds)).toBe(formatted);
    });
});

describe('formatRetryPolicy', () => {
    test('formats the retried events and the duration', () => {
        expect(formatRetryPolicy({ on_events: ['no-capacity', 'error'], duration: 3600, resubmission_attempt: 0 })).toBe(
            'no-capacity, error for 1h',
        );
    });

    test('returns null if the run is not retried', () => {
        expect(formatRetryPolicy(null)).toBeNull();
    });
});

describe('relative times', () => {
    const now = Date.parse('2026-12-14T10:12:00+00:00');

    test('formats times to come and times past', () => {
        expect(formatRelativeTime('2026-12-14T10:17:00+00:00', now)).toBe('in 5 minutes');
        expect(formatRelativeTime('2026-12-14T10:07:00+00:00', now)).toBe('5 minutes ago');
        expect(formatRelativeTime(null, now)).toBeNull();
    });

    test('formats how long the run has been waiting', () => {
        expect(formatWaitingDuration('2026-12-14T10:00:00+00:00', now)).toBe('12 minutes');
        // The server clock may be ahead of the browser clock
        expect(formatWaitingDuration('2026-12-14T10:12:30+00:00', now)).toBe('0 seconds');
    });
});
