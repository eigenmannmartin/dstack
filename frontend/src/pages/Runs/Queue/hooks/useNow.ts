import { useEffect, useState } from 'react';

/**
 * Returns the current time, updated every `intervalMs`, so that relative times stay fresh
 * when the data does not change.
 */
export const useNow = (intervalMs: number): number => {
    const [now, setNow] = useState(() => Date.now());

    useEffect(() => {
        const interval = setInterval(() => setNow(Date.now()), intervalMs);

        return () => clearInterval(interval);
    }, [intervalMs]);

    return now;
};
