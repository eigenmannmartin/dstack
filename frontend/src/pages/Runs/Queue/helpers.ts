import { formatDuration, intervalToDuration } from 'date-fns';

/**
 * Formats the retry policy of the run, e.g. `no-capacity, error for 1 hour`,
 * or returns `null` if the run is not retried.
 */
export const formatRunRetryPolicy = (run: IRun): string | null => {
    const retry = run.jobs[0]?.job_spec.retry;

    if (!retry) {
        return null;
    }

    const duration = formatDuration(intervalToDuration({ start: 0, end: retry.duration * 1000 }));

    return `${retry.on_events.join(', ')} for ${duration}`;
};
