import { formatDistanceStrict } from 'date-fns';

export type TQueueMove = 'top' | 'up' | 'down' | 'bottom';

export const getQueuedRunName = (item: IQueuedRun): string => item.run.run_spec.run_name ?? '';

/**
 * Returns the request fields that move the run to the top, up, down or to the bottom of the queue,
 * or `null` if the run is not in the queue or can't move further that way.
 */
export const getQueueMoveAnchor = (
    queue: IQueuedRun[],
    runName: string,
    move: TQueueMove,
): Pick<TMoveRunInQueueRequestParams, 'before_run_name' | 'after_run_name'> | null => {
    const index = queue.findIndex((item) => getQueuedRunName(item) === runName);
    const lastIndex = queue.length - 1;

    if (index < 0) {
        return null;
    }

    switch (move) {
        case 'top':
            return index > 0 ? { before_run_name: getQueuedRunName(queue[0]) } : null;
        case 'up':
            return index > 0 ? { before_run_name: getQueuedRunName(queue[index - 1]) } : null;
        case 'down':
            return index < lastIndex ? { after_run_name: getQueuedRunName(queue[index + 1]) } : null;
        case 'bottom':
            return index < lastIndex ? { after_run_name: getQueuedRunName(queue[lastIndex]) } : null;
    }
};

/**
 * Formats a duration in seconds with its whole days, hours, minutes and seconds, e.g. `1h 30m`.
 */
export const formatDurationSeconds = (seconds: number): string => {
    const units: [number, string][] = [
        [86400, 'd'],
        [3600, 'h'],
        [60, 'm'],
        [1, 's'],
    ];
    const parts: string[] = [];
    let rest = Math.max(Math.round(seconds), 0);

    units.forEach(([size, unit]) => {
        if (rest >= size) {
            parts.push(`${Math.floor(rest / size)}${unit}`);
            rest %= size;
        }
    });

    return parts.length ? parts.join(' ') : '0s';
};

/**
 * Formats the retry policy of a queued run, e.g. `no-capacity, error for 1h`.
 */
export const formatRetryPolicy = (retry: IQueuedRunRetry | null | undefined): string | null => {
    if (!retry) {
        return null;
    }

    return `${retry.on_events.join(', ')} for ${formatDurationSeconds(retry.duration)}`;
};

/**
 * Formats how long ago the time was or how soon it comes, e.g. `in 5 minutes` or `5 minutes ago`.
 */
export const formatRelativeTime = (time: string | null | undefined, now: number): string | null => {
    if (!time) {
        return null;
    }

    return formatDistanceStrict(new Date(time), now, { addSuffix: true });
};

/**
 * Formats how long the run has been waiting, e.g. `12 minutes`.
 */
export const formatWaitingDuration = (waitingSince: string, now: number): string => {
    return formatDistanceStrict(Math.min(new Date(waitingSince).getTime(), now), now);
};
